# Quarentena e bloqueio por qualidade

Como a solução trata os lançamentos que violam o contrato de dados: o que vai para a quarentena, o que para o dia, quem é avisado e como o dado volta a ser publicado.

## 1. Uma quarentena por camada

| Camada | Situação | Destino | Onde é decidido |
|---|---|---|---|
| Bronze | Cabeçalho fora do contrato: o arquivo não é o dataset esperado | O dia inteiro não é ingerido | `bronze_job` |
| Bronze | Linha com número de colunas diferente de 12: não dá para saber qual valor é de qual campo | `bronze.lancamento_rejeitado`, com a linha inteira em texto, o primeiro campo e o motivo. As demais linhas seguem | `bronze_job` |
| Bronze | Linhas sem estrutura acima do limite (15% do arquivo; `--limite_rejeitadas`): sinal de layout trocado ou de delimitador quebrado na origem | O dia inteiro não é ingerido | `bronze_job` |
| Silver | Linha válida | `silver.lancamento` | `silver_job` |
| Silver | Linha interpretável que viola uma regra do contrato | `silver.lancamento_quarentena`, com os motivos | `silver_job` |
| Gold | A gold só agrega o que a silver aprovou: não há linha a rejeitar. Se a avaliação de qualidade da gold reprova | O dia não fecha (seção 9) | `gold_job` (portão no fim do job) |

Nada é descartado em silêncio. Na bronze: linhas do arquivo = linhas do dia + linhas sem data válida + linhas de outros dias + rejeitadas, e o job confere o que gravou. Na silver: bronze = silver + quarentena, e o job confere isso antes e depois de gravar. Na amostra não há nenhuma linha rejeitada na bronze. A linha com data de processamento vazia ou inválida entra no dia do arquivo em que chegou; num arquivo único com vários dias (a amostra), ela entraria na quarentena de cada dia processado. Linha com data válida de outro dia não é ingerida pelo processamento do dia.

## 2. Regras que mandam para a quarentena

Implementadas em `src/saldo_contrato/quality_rules.py`, uma função por regra. São as regras de qualidade da seção 2.3 do enunciado, mais a de tipo e domínio.

| Código gravado em `motivos_rejeicao` | Regra do contrato | Reprova quando | Na amostra |
|---|---|---|---|
| `campo_obrigatorio_ausente` | Completude: campos NOT NULL | Algum dos 12 campos nulo ou só com espaços, inclusive `dt_processamento` | 2.411 |
| `tipo_ou_dominio_invalido` | Tipos e valores enumerados do schema | Valor não é decimal com até 2 casas; `dt_lancamento` fora de `yyyy-MM-dd HH:mm:ss` (fração de segundo aceita); `dt_processamento` fora de `AAAA-MM-DD`; `flag_estorno` fora de `true`/`false`; `tipo_contrato` ou `tipo_lancamento` fora da lista | 0 |
| `valor_nao_positivo` | `valor_lancamento > 0` | Valor ≤ 0 | 3.989 |
| `data_lancamento_futura` | `dt_lancamento <= dt_processamento` | Data do lançamento (sem a hora) maior que o dia de processamento | 3.257 |
| `cosif_fora_do_dominio` | `cod_cosif` existe no domínio COSIF | Código ausente de `cosif_dominio` | 3.309 |
| `id_transacao_duplicado` | `id_transacao` único globalmente | Entre as linhas aprovadas nas regras acima: id já publicado em dia anterior, ou não é o lançamento mais antigo do dia | 3.080 |
| **Total** | | | **16.046 de 199.998 (8,02%)** |

A regra de data futura só é avaliada quando a data de processamento da linha é válida. Uma linha pode violar mais de uma regra; `motivos_rejeicao` lista todas (na amostra, nenhuma linha viola duas).

Caso conhecido que fica para decisão da área de negócio: as 2.411 linhas com `id_conta` vazio têm o `id_contrato` no formato `CTA…-CTR…`, do qual a conta poderia ser deduzida. A solução **não repara**: o contrato define o campo como obrigatório, e preencher um campo contábil por dedução é decisão de negócio, não de engenharia. Se a área decidir pelo reparo, ele entra como regra explícita na silver, e a linha deixa de ir para a quarentena.

## 3. O que a quarentena guarda

Tabela `silver.lancamento_quarentena`, Iceberg V3, particionada por `dt_processamento`.

| Coluna | Tipo | Conteúdo |
|---|---|---|
| `id_transacao`, `id_contrato`, `id_conta`, `cod_agencia`, `tipo_contrato`, `tipo_lancamento`, `valor_lancamento`, `dt_lancamento`, `dt_processamento_origem`, `cod_cosif`, `flag_estorno`, `id_lote` | texto | O valor **como chegou** no arquivo (campo vazio aparece como nulo). Sem conversão: é o que permite ver por que a linha foi reprovada |
| `dt_processamento` | data | Partição: o dia da execução. Para uma linha que veio com a data vazia ou inválida, é o dia do arquivo em que ela chegou; o texto original está em `dt_processamento_origem` |
| `motivos_rejeicao` | lista de texto | Todos os códigos de regra violados |
| `_arquivo_origem` | texto | Arquivo de onde a linha veio |
| `_run_id` | texto | Execução que a classificou (no Glue, o id da execução do job) |
| `_processado_em` | data e hora | Quando foi classificada |

A quarentena de um dia é **substituída** a cada execução **concluída** da silver para aquele dia; o histórico fica nos snapshots do Iceberg. Uma execução bloqueada pelo limite não grava nada: a tabela mantém a última avaliação concluída do dia (ou nada, se nunca houve), e o que foi reprovado nessa execução aparece só no evento `qualidade_avaliada` do log, como contagem por regra. Para ver as linhas de um dia bloqueado, consulta-se a bronze ou reexecuta-se a silver com um limite maior. Gravar a quarentena também nos dias bloqueados, para apoiar a decisão, é uma evolução possível.

`silver.dq_metricas` guarda, por dia e regra, quantas linhas foram avaliadas e reprovadas (`pct_reprovadas` é fração, de 0 a 1).

## 4. Por que existe um limite que bloqueia o dia

A quarentena resolve o problema de linhas ruins isoladas: elas ficam de fora e o saldo é calculado com as boas. Isso deixa de ser seguro quando **muitas** linhas são reprovadas, porque aí o problema provavelmente não está nas linhas, e sim no lote:

- um domínio COSIF desatualizado ou truncado reprovaria quase tudo com `cosif_fora_do_dominio`;
- um lote de dia anterior reemitido pela origem com a data de processamento de hoje (mesmos `id_transacao`) seria quase todo `id_transacao_duplicado`;
- uma mudança de formato de `dt_lancamento`, ou do valor entre aspas com vírgula decimal, cairia em `tipo_ou_dominio_invalido` (vírgula decimal sem aspas muda o número de colunas e bloqueia já na bronze).

O mesmo arquivo do dia enviado de novo **não** entra aqui: reprocessar o dia dá o mesmo resultado, porque a unicidade só olha os dias anteriores.

Nesses casos, publicar "o que sobrou" produziria um saldo consolidado calculado sobre uma fração dos lançamentos, com aparência de normal. Para um número que alimenta a contabilidade, um saldo ausente é melhor que um saldo errado e silencioso: o ausente é notado e corrigido; o errado se propaga, e como o saldo é acumulado, contamina os dias seguintes.

Por isso a silver tem um limite (`--limite_quarentena`): se a fração de linhas reprovadas do dia passar dele, o job falha **sem gravar nada**, os dias já fechados continuam fechados, e a decisão de publicar passa a ser de uma pessoa.

Sobre o valor:
- O padrão é **15%**. A amostra tem cerca de 8% por dia; 15% fica acima do ruído conhecido e bem abaixo de qualquer um dos cenários de lote ruim, que reprovam a maior parte do dia.
- É um parâmetro, não uma constante: quem conhece o dado pode ajustá-lo, e liberar um dia específico é rodar a silver com outro limite, de forma explícita e registrada no log.
- Não há base estatística para os 15%: com três dias de amostra não se calibra um limite. Em produção ele seria calibrado pelo histórico (por exemplo, relativo à média e à variação dos últimos 30 dias), e por regra, já que 20% de COSIF inválido e 20% de duplicatas contam histórias diferentes.

Há um nível de **aviso** abaixo do bloqueio (10% por padrão, variável `alerta_quarentena` do Terraform): o dia é publicado e a equipe é notificada.

## 5. Quem é avisado

| Evento | Como chega | Implementado em |
|---|---|---|
| Fração em quarentena acima do aviso (10%) | Alarme do CloudWatch sobre a métrica `FracaoQuarentena`, extraída do evento `qualidade_avaliada` do log → SNS | `infra/pipeline/observability.tf` |
| Fração acima do limite (15%): dia bloqueado | O job termina em falha → EventBridge → SNS. O motivo está no evento `job_falhou` do log | `observability.tf` |
| Cabeçalho fora do contrato, ou linhas sem estrutura acima do limite: ingestão bloqueada | Idem (falha do `bronze_job`) | `observability.tf` |
| Qualquer linha sem estrutura, mesmo abaixo do limite | Alarme do CloudWatch sobre a métrica `LinhasRejeitadasBronze`, extraída do campo `linhas_rejeitadas` do evento `job_concluido` da bronze → SNS. O dia segue, mas essas linhas ficam fora do saldo: alguém precisa olhar `bronze.lancamento_rejeitado` e decidir com a origem | `observability.tf` |
| Nenhum dia fechado em 26 horas | Alarme do CloudWatch. Nesta entrega não notifica em nenhum ambiente (não há execução agendada); `execucao_diaria = true` liga o envio ao SNS | `observability.tf` |
| Avaliação do Glue Data Quality de uma camada (bronze, silver ou gold) com regra reprovada: a etapa seguinte não roda; na gold, o dia não fecha | Evento do serviço no EventBridge → SNS, e falha do job da camada (EventBridge → SNS). Se a avaliação terminar sem resultado, o job da camada também falha e a etapa seguinte não roda. Não vem da quarentena: indica defeito no job da camada (ver seção 9) | `observability.tf` |

Acima do limite chegam os dois avisos, o de volume e o de falha do job, porque a fração é registrada no log antes da verificação que bloqueia.

Os alertas estão no Terraform e implantados; em homologação um alarme foi visto disparando e o tópico entregou notificação por e-mail (`docs/observability.md`). Não há hoje aviso por regra (por exemplo, "COSIF inválido dobrou"): as contagens por regra estão no log e em `silver.dq_metricas`, e um alarme por regra é uma extensão direta.

## 6. Onde olhar os dados em quarentena

Local (Docker):

```
make quarentena        # linhas por dia e motivo
make sql Q="SELECT * FROM glue_catalog.silver.lancamento_quarentena WHERE dt_processamento = DATE'2026-08-22' AND array_contains(motivos_rejeicao, 'cosif_fora_do_dominio') LIMIT 20"
make sql Q="SELECT * FROM glue_catalog.silver.dq_metricas ORDER BY dt_processamento, regra"
```

Na AWS, as tabelas estão no Glue Data Catalog. Como são Iceberg V3, o Amazon Athena não as lê (na data da entrega); a consulta é por Spark (notebook do Glue ou do EMR) ou por Amazon Redshift, que segundo a documentação da AWS consultada em dezembro de 2026 lê V3 com restrições de tipos. Para a área de negócio, o caminho desenhado é uma visão sobre a quarentena num motor que leia a coluna de lista (o Redshift de consumo não lê tipos complexos em Iceberg V3; ver `docs/architecture.md`, seção 8), com acesso restrito por Lake Formation. Isso está no desenho, não implementado. Se o acesso por Athena for requisito, a alternativa é manter a tabela de quarentena em Iceberg V2, o que contraria a exigência de V3 para todo dado e por isso não foi feito.

## 7. Como uma linha sai da quarentena

Não existe "editar a linha na quarentena". A bronze guarda tudo como chegou, e a silver reavalia o dia inteiro a cada execução. Corrige-se a causa e reprocessa-se o dia:

| Causa | Correção | Depois |
|---|---|---|
| Domínio COSIF desatualizado | Atualizar o arquivo de domínio | Reexecutar silver e gold do dia: as linhas passam a ser válidas sozinhas |
| Erro na origem (valor, data, campo ausente) | A origem reenvia o arquivo do dia | Reexecutar bronze, silver e gold do dia |
| Duplicata legítima (id reutilizado pela origem) | Decisão da área de negócio com a origem | Reenvio com id correto |
| Regra a mudar (por exemplo, reparar `id_conta`) | Decisão de negócio; mudança de código | Reprocessar os dias afetados |

Reprocessar um dia invalida esse dia e os seguintes, que precisam ser refeitos em ordem, porque a unicidade e o saldo acumulado dependem dos dias anteriores (ver `docs/runbook.md`).

## 8. O que é automático e o que não é

Automático hoje:
- separar válidos de reprovados e registrar os motivos;
- registrar as métricas por regra;
- bloquear o dia acima do limite, sem gravar nada;
- bloquear a ingestão de arquivo com cabeçalho fora do contrato; separar as linhas sem estrutura na tabela de rejeitados e bloquear o dia se passarem do limite;
- avaliar cada camada no AWS Glue Data Quality e só liberar a etapa seguinte (ou fechar o dia) com todas as regras aprovadas;
- avisar (falha de job, volume de quarentena, ausência de fechamento): definido no Terraform e implantado (seção 5);
- reavaliar todas as linhas a cada reprocessamento.

Não é automático, de propósito: **liberar um dia bloqueado** e **reparar um valor**. As duas ações mudam o que entra na contabilidade e ficam com uma pessoa.

Automatizações possíveis, não implementadas:
1. Reprocessar sozinho os dias com `cosif_fora_do_dominio` quando o domínio COSIF for atualizado (evento de novo arquivo no landing dispara a DAG para esses dias).
2. Abrir chamado para a origem com o resumo por motivo quando a quarentena passar do aviso.
3. Enviar à origem, todo dia, o arquivo das linhas reprovadas com os motivos.
4. Alarme por regra, com limite calibrado pelo histórico.

## 9. O papel do AWS Glue Data Quality: portão de cada camada

A quarentena (separar a linha boa da ruim e guardar a ruim com o motivo) é feita pelo job, em PySpark, por três motivos:

1. Separar válidos de reprovados linha a linha é transformação, e o Glue Data Quality, mesmo com resultados por linha, só **marca** as linhas; filtrar e gravar a quarentena continua sendo código do job.
2. A avaliação dentro do job depende do runtime do Glue (biblioteca `awsgluedq`): não roda na imagem Spark + Iceberg usada aqui nem nos testes com pytest. As regras em PySpark rodam iguais no Docker, nos testes automatizados e no Glue.
3. A regra de unicidade entre dias, contra o histórico e com critério de desempate, não é uma regra de coluna.

O Glue Data Quality entra no fim do job de cada camada, como portão. As regras estão em DQDL, um arquivo por camada (`src/saldo_contrato/rules/`), e o Terraform registra esses mesmos arquivos no serviço:

| Camada | Tabela avaliada | Regras | O que acontece se reprovar |
|---|---|---|---|
| Bronze | `bronze.lancamento_raw` | 6: o dia tem linhas, tem as 16 colunas, partição e colunas de linhagem preenchidas | A silver do dia não roda |
| Silver | `silver.lancamento` | 15: chave única no dia (a unicidade contra os dias anteriores é do job da silver), completude dos campos do contrato, valor positivo, domínios, data não futura (sem a regra de COSIF no domínio, que o job aplica) | A gold do dia não roda |
| Gold | `gold.saldo_contrato_diario` | 12: chave (dia, contrato) única, completude, créditos e débitos não negativos, movimento = créditos − débitos | O dia não fecha |

Quem avalia é o job da própria camada, como último passo, depois de gravar: ele roda o transform do Glue Data Quality sobre o dia e, se todas as regras passarem, registra a etapa `qualidade_<camada>` na tabela de controle. O job seguinte confere essa etapa antes de rodar, então o portão vale mesmo para quem dispara um job à mão. O serviço guarda a nota e o resultado de cada regra e publica o resultado no EventBridge. O job `qualidade_job` fica para reavaliar uma camada à mão.

Como a quarentena já tirou as linhas reprovadas, numa camada correta todas as regras passam. Uma regra reprovada significa que o job da camada deixou passar o que não devia, e gera alerta.

Fora da AWS o serviço não existe. Na demonstração local e nos testes, os mesmos arquivos DQDL são avaliados por um avaliador pequeno do pacote (`dqdl.py`), que cobre só os tipos de regra usados. Na AWS, os portões pelo serviço rodaram em homologação nas três camadas (6, 15 e 12 regras aprovadas), dentro do job de cada uma; em produção nenhum job rodou.
