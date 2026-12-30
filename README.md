# data-aurora

DAGs e pacote Python do Airflow da Aurora (https://pipeline.aurorapeople.ai).
A infraestrutura (ECS, bucket, sidecar de sync) está em `iac-aurora/pipeline`.

## Arquitetura

Mesmas regras do `ia-aurora` (hexagonal): a DAG é só o adaptador de entrada; a regra fica no pacote
`data_aurora`, que não importa Airflow e é testado sem ele.

`data_aurora` é só o espaço de nomes: todos os repositórios publicados no Airflow dividem o mesmo
processo Python, e um nome único evita que dois `services` ou `people` se confundam. O significado
fica nos subpacotes, um por domínio (o serviço com que a DAG trabalha), mais `shared`:

```
dags/                                  → adaptador de entrada: agenda, parâmetros, retries; chama o caso de uso
src/data_aurora/
  container.py                         → DI: único lugar que conhece as classes concretas
  shared/                              → comum a todos os domínios
    domain/   errors, entities (ServiceHealth), ports (SecretsPort, HealthPort)
    services/ healthcheck
    adapters/ secrets_manager (boto3)
    settings.py, logging.py
  people/                              → tudo que fala com o People
    domain/   entities, ports (PeoplePort)
    services/ close_expired_collections, send_deadline_reminders
    adapters/ people_http (requests)
tests/                                 → pytest; tests/people espelha o domínio; test_dags.py só roda com Airflow (CI)
```

Novo domínio (ex.: `ia`): `data_aurora/ia/{domain,services,adapters}`, ligação no `container.py`,
DAG em `dags/` e testes em `tests/ia/`.

Regras (as do `ia-aurora/.cursor/rules/02-ia-hexagonal-architecture.mdc`):

- caso de uso depende de port, nunca de `requests`/`boto3`;
- um domínio não importa outro; o que for comum vai para `shared`;
- DI só em `container.py`; configuração só em `shared/settings.py`;
- a task importa o container **dentro** da função, para o parse do scheduler não abrir conexão;
- log de entrada/saída/erro em todo caso de uso e adaptador; nunca logar segredo, token ou texto de colaborador;
- toda operação disparada por DAG precisa ser idempotente no serviço de destino.

## DAGs

| DAG | Agenda | Situação |
|---|---|---|
| `data_aurora_healthcheck` | manual | Confere pacote, configuração e `GET /health` do People |
| `people_close_expired_collections` | 1x por dia, 00:05 de Brasília (`5 3 * * *` UTC). Todo prazo termina às 23:59:59 de Brasília, então só vence algo à meia-noite; retentativa a cada 10 min | Chama `POST /internal/cycles/close-expired-collections` do People (fase 3 de `people-aurora/docs/plan-prazo-encerramento-ciclo.md`). Erro de configuração falha na hora, sem retentativa. Depois (`all_done`): `ciclos_para_gerar` (os ciclos encerrados agora + os encerrados à mão nos últimos `dias_varredura` dias, padrão 7, por `GET /internal/cycles/collection-closed`) → `disparar_geracao` (uma execução de `people_generate_cycle_results` por ciclo; nada em `dry_run`). Ver "Esteira de geração" |
| `people_generate_cycle_results` | disparada pelo encerramento (acima) ou à mão com `cycle_id`; nasce pausada; 1 retentativa por passo em 10 min | **Esteira de geração de um ciclo**: uma tarefa por passo de `data_aurora.esteira.PASSOS`, na ordem, e `resumo` no fim. Parâmetros `cycle_id` (obrigatório), `dry_run`, `limite` (por passo, padrão 100), `teto_custo_usd` (da execução inteira, padrão 20, repartido entre os passos). Ver "Esteira de geração" |
| `people_send_deadline_reminders` | 1x por dia, 09:00 de Brasília (`0 12 * * *` UTC); 1 retentativa em 10 min | Chama `POST /internal/cycles/send-deadline-reminders` do People: lembrete (e-mails E-08/E-09) a quem não concluiu a conversa, nos ciclos em coleta cujo prazo cai daqui a até 3 dias de calendário (param `days_before`). Um envio por prazo, marcado no log do ciclo; prorrogar gera novo lembrete. `dry_run` só lista |
| `people_generate_facet_evidence` | 1x por dia, 00:35 de Brasília (`35 3 * * *` UTC), 30 min depois do encerramento; nasce pausada | Evidência por faceta (F6 de `ia-aurora/docs/plan-evidencias-por-faceta-dag.md`, contrato `ia-aurora/docs/contracts/facet-evidence-internal.md`): versão na IA → pendentes no People → por conversa, entrada → IA → `PUT`. Parâmetros `cycle_id`, `dry_run`, `limite` (1–500, padrão 50). Erro numa conversa não para as outras; para a execução: versão da IA mudou no meio (409), chave recusada (401/403) ou todas as conversas falharam. Publica o Dataset `aurora://people/facet_evidence`. **Só manual** (reexecução) desde a frente ESTEIRA: a rotina é o passo `evidencia` da esteira de geração |
| `people_generate_facet_rubric_score` | manual (reexecução); nasce pausada | Etapa 1 da nota. Até a frente ESTEIRA era agendada pelo Dataset da evidência; a rotina agora é o passo `etapa_1` da esteira de geração |
| `people_generate_facet_rubric_stages` | manual (reexecução; o código já era `schedule=None`); nasce pausada; 1 retentativa em 10 min | Nota da faceta em três etapas (Fase 4 de `ia-aurora/docs/plan-nota-tres-etapas.md`, contrato `ia-aurora/docs/contracts/facet-rubric-score-stages.md`): `ler_gestor` (pendentes `GET /internal/manager-readings/pending` → entrada → IA `ia.manager.reading` → `PUT .../manager-reading`) → `etapa_2` → `etapa_3` (rotas do avaliador com `stage`; 409 `not_eligible` na entrada = nada a fazer). Parâmetros `cycle_id`, `dry_run` (só lista e conta), `limite` (por passo), `teto_custo_usd` (da execução inteira: cada passo recebe o que sobrou). Publica `aurora://people/facet_rubric_stages`. Último passo `analise` (Análise da Aurora por pessoa, regra `all_done`: roda mesmo com passo anterior sem trabalho ou em falha; enfileira só com `cycle_id`). E-mail de sucesso só no fim, com os quatro passos |
| `people_generate_result_analysis` | manual (reexecução); nasce pausada; 1 retentativa em 10 min | Análise da Aurora por pessoa (D-05 de `docs/plan-resultados-v4.md`, contrato `people-aurora/docs/contrato-resultados-v4.md` §3.3 a §3.5). Notas e análises são geradas em segundo plano quando a coleta do ciclo fecha (que é também a liberação dos resultados): a rotina é o passo `analise` da esteira `people_generate_cycle_results`; esta DAG é para rodar de novo à mão. Com `cycle_id`: `POST /internal/cycles/:id/result-analyses/enqueue` (enfileira as análises ausentes ou vencidas; 404/405/501 = rota ainda não publicada, segue com a fila) → fila `GET /internal/result-analyses/pending` → por pedido, entrada → IA (`ia.result.analysis` pela Lambda de `IA_RUBRIC_SCORE_LAMBDA`, ou HTTP) → `PUT` (`ready` ou `failed`). Sem `cycle_id` ou em `dry_run` não enfileira: só o que já está na fila. Parâmetros `cycle_id`, `user_ids`, `retry_failed` (reenfileira também as que falharam), `dry_run`, `limite`, `teto_custo_usd` (US$ 0,30 por pessoa, estimativa medida por consumo em dev, preço não conferido). A fila não filtra: ciclo e pessoas são filtrados na esteira. Fora do Airflow: passo `analise` de `scripts/rodar_etapas_local.py` |

Toda DAG: `catchup=False`, `max_active_runs=1`, tag `data-aurora`.

## Esteira de geração (encerramento da coleta → notas → textos)

O encerramento da coleta do ciclo é o **momento único de geração** (`docs/plan-resultados-v4.md` §9, Q1/Q2/Q10):
ninguém precisa abrir tela. A coleta fecha pelo agendador (prazo vencido) ou pelo RH na tela.

```
people_close_expired_collections (00:05)
  encerrar ──► ciclos_para_gerar ──► disparar_geracao ──(TriggerDagRunOperator, conf={"cycle_id"})──►
  people_generate_cycle_results (uma execução por ciclo, max_active_runs=1)
  evidencia → conhecimento_hard → etapa_1 → ler_gestor → etapa_2 → etapa_3 → referencia_hard → faixa_hard
  → analise → evolucao → resumo
```

- `ciclos_para_gerar` junta os ciclos que `encerrar` acabou de encerrar e os encerrados à mão pelo RH nos últimos
  `dias_varredura` dias (`GET /internal/cycles/collection-closed?closed_since=`, people-aurora
  `docs/contrato-resultados-v4.md`, subseção ESTEIRA; rota ainda não publicada = segue só com os de hoje). Um ciclo
  encerrado à mão é gerado na varredura do dia seguinte. Repetir um ciclo já gerado só custa leitura.
- **Por que `TriggerDagRunOperator`:** é nativo no Airflow 2.8 e leva `conf` (o `cycle_id`) para a execução
  disparada. O Dataset não leva parâmetros nesta versão (o mesmo motivo que já deixava a DAG das etapas manual) e
  agendar a esteira para "todos os ciclos" não deixa a análise enfileirar (precisa do ciclo).
- **Lista única de passos:** `src/data_aurora/esteira.py`, `PASSOS`. O script local e a DAG leem a mesma lista; a
  DAG cria uma tarefa por passo. Acrescentar um passo = **uma linha** em `PASSOS`:
  `Passo("nome", executar, depende_de=("passo_anterior",), peso=1)`, com `executar(container, ctx) -> dict` (resumo
  só com contagens e custo, no formato dos outros passos) no módulo da sua frente.
- **Ordem:** `evidencia → conhecimento_hard → etapa_1 → ler_gestor → etapa_2 → etapa_3 → referencia_hard →
  faixa_hard → analise (por_pessoa e visões do ciclo) → evolucao (Minha Evolução)`. `faixa_hard` depende de
  `referencia_hard` e de `conhecimento_hard`; `evolucao`
  depende de `analise`; a análise não depende das etapas nem da hard skill (a nota já gravada basta). Antes de
  enfileirar, a análise pergunta à IA a versão do prompt e manda `promptVersion` (`{visão: versão}`) ao People.
- **Conhecimento observado da hard skill (`conhecimento_hard`):** passo próprio, sempre na lista, depende de
  `evidencia`. Antes ia dentro da etapa 1 (`hard_conhecimento:<competencyId>`); agora a etapa 1 só avalia facetas
  (`kind: facet`) e ignora os itens `kind: hard`. Fluxo: `knowledgeVersion` na IA
  (`GET /api/v1/ia/internal/hard-skill-knowledge/version`) → pendentes do ciclo no People
  (`GET /internal/cycles/:cycleId/hard-skill-knowledge/pending?knowledgeVersion=`) → por conversa,
  `facet-evidence-input` → IA em lotes de até 8 `competencyIds` (`ia.hard_skill.knowledge` pela Lambda de
  `IA_RUBRIC_SCORE_LAMBDA`, ou `POST /api/v1/ia/internal/hard-skill-knowledge`) → `PUT
  /internal/conversations/:id/hard-skill-knowledge` (`inputDigest` da entrada, `knowledgeVersion`, `model`, `rows`).
  Conversa sem hard skill no perfil não chama a IA. US$ 0,05 por chamada (estimativa do avaliador). Peso 0,15, tirado
  da etapa 1 (que passou de 1 para 0,85): ~3 hard skills para 15 a 20 facetas por perfil.
- **Extração de indicadores em três etapas (só com `ESTEIRA_NOTA_INDICADORES=1`):** `indicadores_1` (logo depois de
  `etapa_1`; depende de `evidencia`) e, depois de `etapa_3`, `indicadores_2` (+ conversa do gestor; depende de
  `indicadores_1` e `ler_gestor`) e `indicadores_3` (+ validação do gestor; depende de `indicadores_2`). O LLM dá um
  grau 0, 1 ou 2 por indicador; nenhuma nota, cargo ou calibração entra aqui, e hard skill nunca é pedida. Fluxo por
  etapa N: `GET /api/v1/ia/internal/facet-indicators/version?stage=N` (`indicatorVersion`) →
  `GET /internal/cycles/:cycleId/facet-indicators/pending?stage=N&indicatorVersion=&limit=` → por conversa,
  `GET /internal/conversations/:id/facet-indicators-input?stage=N` (409 `not_eligible` = nada a fazer, ignorada) mais os
  textos do colaborador (`facet-rubric-score-input`) → IA em lotes de até 8 `facetIds` (`ia.facet.indicators` pela
  Lambda de `IA_RUBRIC_SCORE_LAMBDA`, ou `POST .../facet-indicators`) → um `PUT
  /internal/conversations/:id/facet-indicators` com todas as facetas. Como o PUT substitui a etapa inteira, **se uma
  faceta da conversa falhar nada dela é gravado**: vale o que já estava, a conversa conta em `errors` (e as facetas em
  `failed_facets`) e volta como pendente. US$ 0,01 por faceta levada ao LLM (nunca medido); peso 0,2 cada. Caso de uso:
  `people/services/generate_facet_indicators.py`.
- **Cálculo das notas A, C, D, F e G (só com `ESTEIRA_NOTA_INDICADORES=1`):** `calcular_notas`, depois das três
  extrações e sem depender delas (calcula o que já está gravado). Fluxo:
  `GET /api/v1/ia/internal/facet-indicator-score/calculate/version` (`calcVersion`) →
  `GET /internal/cycles/:cycleId/facet-score/calc-pending?calcVersion=&limit=500` → IA
  `POST .../facet-indicator-score/calculate`, só com as linhas que têm `indicadores` →
  `PUT /internal/cycles/:cycleId/facet-score/calc` (linhas da IA com o `positionLevel` da lista; as sem graus só como
  `{key}`), em voltas até não haver linha nova ou até uma volta não gravar nada. Sem LLM: custo zero, peso 0; mudar
  calibração, constante ou parâmetro só pede este passo. Rota ausente = sem trabalho, com aviso; volta em falha para a
  execução (falha sem nada gravado faz o passo falhar). Em produção o People recusa as duas rotas (403). Resumo:
  `pending_total`, `updated`, `created`, `retired`, `ignored`, `people_skipped` (`otherModel`, `withoutGrades`: linhas
  que o People deixa fora da lista), `without_position_level`, `errors`. Caso de uso:
  `people/services/calculate_facet_scores.py`.
- **Modelo H em sombra (só com `ESTEIRA_NOTA_INDICADORES=1`):** `modelo_h`, logo depois de `calcular_notas` (que, em
  falha, o pula). Só pela Lambda de `IA_RUBRIC_SCORE_LAMBDA`, com o evento `kind: facet_model_h` (ia-aurora
  `docs/contracts/facet-model-h-worker.md`): o worker lista os pendentes no People, escolhe entre as notas F e G (com o
  modelo só onde elas divergem) e grava. A esteira invoca em voltas de 50 linhas, com o que sobrou do teto do passo, até
  `remaining` 0, o teto acabar ou uma volta não avançar. `dry_run`: uma invocação que só conta (até 500 linhas). Lambda não
  configurada ou rota ausente no People = sem trabalho, com aviso. Invocação que falha para o passo; sem nada gravado, ele
  falha. Peso 0,4; perto de US$ 0,05 por decisão. Resumo: `pending_total`, `remaining`, `without_judge`, `with_judge`,
  `chose_f`, `chose_g`, `review`, `no_evidence`, `not_scorable` (não dão para calcular e seguem pendentes),
  `failure_reasons`, `rounds`, `no_progress`, `errors`. Caso de uso:
  `people/services/generate_facet_model_h.py`.
- **Modelo E em sombra (só com `ESTEIRA_NOTA_INDICADORES=1`; `CONTRATO-MODELOS-EFG.md` §1.5):** `etapa_1_e` (logo
  depois de `indicadores_1`; depende de `evidencia`), e depois de `indicadores_3`/`calcular_notas`,
  `etapa_2_e` (depende de `ler_gestor` e `etapa_1_e`) e `etapa_3_e` (depende de `etapa_2_e`). O mesmo caso de uso do
  avaliador de rubrica (`generate_facet_rubric_score.py`) com `result_model="e"`: versão
  `GET .../facet-rubric-score/version?[stage=N&]resultModel=e`, pendentes `GET /internal/facet-rubric-score/pending?
  rubricScoreVersion=&limit=&cycleId=&[stage=N&]resultModel=e`, entrada
  `GET /internal/conversations/:id/facet-rubric-score-input?rubricScoreVersion=&[stage=N&]resultModel=e`, IA (mesmo
  evento `ia.facet.rubric_score` ou `POST .../facet-rubric-score`) com `resultModel: "e"` no corpo, gravação
  `PUT /internal/conversations/:id/facet-rubric-score` com `resultModel: "e"`. Para o B nenhuma chamada muda. Rota
  ausente (404/405/501) ou IA que devolve para o E a mesma versão do B = sem trabalho, com aviso; entrada sem
  `resultModel: "e"` (People que não conhece o E) é ignorada sem chamar a IA; 409 `not_eligible` (sem nível de cargo)
  é ignorada. US$ 0,05 por chamada e os mesmos pesos das etapas do B. Resumo com `result_model` e
  `route_unavailable`.
- **Análise por modelo:** `ESTEIRA_ANALISE_MODELOS` (ex.: `a,c,d,e,f,g`) escolhe os modelos em sombra cujas análises
  entram na fila junto com as do oficial; valor inválido é ignorado com aviso. Sem a variável: `a,c,d` com a nota com
  indicadores ligada, nenhum com ela desligada.
- **Regras:** todas as tarefas com `all_done` (passo sem trabalho ou em falha não impede os seguintes); passo cuja
  dependência falhou ou foi pulada é pulado (`skipped`); teto de custo da execução inteira repartido pelo `peso` entre
  o passo e os seguintes (o que um passo não gasta passa adiante; peso 0 = sem teto próprio, caso da evidência);
  `dry_run` só conta; idempotente (cada passo pergunta ao People os próprios pendentes). `resumo` escreve uma linha
  por passo (situação, pendentes, gerados, pulados, falhas, chamadas, custo estimado, tokens informados pela IA),
  manda o e-mail de sucesso e falha se algum passo falhou.
- **Consumo (D-07):** o adaptador da IA vem envolvido por `shared/consumo_ia.MedidorConsumoIA`, que soma o `consumo`
  das respostas (leitura do gestor, avaliador de rubrica e extração de indicadores informam `tentativas`, `tokensEntrada`, `tokensSaida`). A
  extração de evidência e a Análise da Aurora não devolvem consumo: o custo delas no resumo é a estimativa por
  chamada (`fonte_custo`). A análise custa US$ 0,30 por pessoa (estimativa medida por consumo em dev em 15/12/2026,
  preço não conferido).
- **À mão, fora do Airflow:** `scripts/rodar_etapas_local.py --cycle-id <id>` roda a mesma lista (só conta sem
  `--executar`), com o resumo final único na última linha.

## Logs

Tudo que o pacote registra vai para o log da task (aba **Logs** de cada execução no Airflow e
logs remotos em S3), porque os loggers ficam sob `airflow.task`. Uma linha por evento, no formato
`evento | chave=valor ...`, para ler na tela e filtrar depois:

| Evento | Quando | Campos principais |
|---|---|---|
| `execucao` | primeira linha de toda task | `dag_id`, `task_id`, `run_id`, `data_logica`, `tentativa`, `max_tentativas`, parâmetros |
| `settings.fonte` / `settings.carregadas` | ao montar a configuração | de onde veio cada chave (`env`, `airflow_variable`, `padrao`, `ausente`); ambiente, host do People, se o segredo está configurado |
| `<caso_de_uso>.inicio` / `.fim` / `.erro` | em volta de cada caso de uso | parâmetros, contagens, `duracao_ms`; no erro, tipo e mensagem |
| `people.http` | cada chamada ao People | `metodo`, `host`, `rota`, `status`, `latencia_ms` (ERROR se status ≥ 400 ou falha de rede) |
| `close_expired_collections.ciclo` | um por ciclo encerrado | `ciclo_id`, `acao` |
| `send_deadline_reminders.ciclo` | um por ciclo/prazo com pendentes | `ciclo_id`, `empresa_id`, `prazo`, `colaboradores`, `gestores`, `enviados`, `falhas`, `acao` |
| `resumo` | última linha da task | totais da execução (também devolvidos como XCom) |

Chaves com `key`, `token`, `secret`, `password`, `senha` ou `authorization` no nome saem como `***`.
Nunca registrar texto de colaborador.

## Avisos por e-mail (SES)

A `people_close_expired_collections` e a `people_send_deadline_reminders` mandam e-mail pelo SES (`noreply@aurorapeople.ai`, domínio verificado):

- **falha:** sempre, depois da última tentativa (não a cada retry), com erro, mensagem, tentativa e link para o log;
- **sucesso:** conforme `data_aurora_notify_success`: `com_mudancas` (padrão: só quando encerrou algum
  ciclo), `sempre` ou `nunca`.

| Variable | Padrão |
|---|---|
| `data_aurora_notify_recipients` | `tech@aurorapeople.ai,lucas.fenelon@aurorapeople.ai,thais.plewka@aurorapeople.ai` |
| `data_aurora_notify_success` | `com_mudancas` |
| `data_aurora_notify_sender` | `Aurora Pipeline <noreply@aurorapeople.ai>` |
| `data_aurora_airflow_base_url` | `https://pipeline.aurorapeople.ai` |

Erro ao enviar o aviso fica no log (`aviso.erro`) e não muda o estado da task. A role das tasks do
Airflow precisa de `ses:SendEmail` na identidade `aurorapeople.ai` (iac-aurora/pipeline).

## Configuração

Cada chave é lida da variável de ambiente (task definition, via iac-aurora) e, se ausente, da Airflow
Variable `data_aurora_<chave em minúsculas>` (Admin → Variables). Variable nunca guarda segredo, só o nome do segredo.

| Chave | Exemplo | Uso |
|---|---|---|
| `DATA_ENVIRONMENT` | `prod` | `dev`, `demo` ou `prod` (padrão `prod`) |
| `PEOPLE_API_URL` | `https://q6f4gw4v40.execute-api.us-east-1.amazonaws.com/api/v1` | base da API do People |
| `PEOPLE_SERVICE_KEY_SECRET_ID` | `grant/prod/people-provisioner` (padrão: `grant/<ambiente>/people-provisioner`) | segredo JSON `{"provisioner_key": "..."}` enviado em `x-aurora-provisioner-key`, a mesma chave que o Grant usa nas rotas `/internal/*` do People |
| `IA_API_URL` | `https://<api-id>.execute-api.us-east-1.amazonaws.com` | origem da API da IA, sem caminho (as rotas já trazem `/api/v1/ia/internal/...`). Só exigida pela `people_generate_facet_evidence` |
| `IA_SERVICE_KEY_SECRET_ID` | `ia/prod/internal-service-key` (padrão: `ia/<ambiente>/internal-service-key`) | segredo JSON `{"service_key": "..."}` (aceita também `key`) enviado em `x-aurora-service-key` |
| `HTTP_TIMEOUT_SECONDS` | `30` | timeout das chamadas HTTP |
| `AWS_REGION` | `us-east-1` | região do Secrets Manager |
| `IA_RUBRIC_SCORE_LAMBDA` | `service-lb-ia-pa2-worker-dev` | Lambda de worker da IA: quando definida, as chamadas longas vão por invocação direta (300 s) em vez da rota HTTP (24 s), cada uma com o seu evento (`ia.facet.rubric_score`, `ia.manager.reading`, `ia.result.analysis`, `ia.hard_skill.reference`, `ia.hard_skill.band`, `ia.facet.indicators`, `ia.hard_skill.knowledge` e, no passo `modelo_h`, `kind: facet_model_h`) |
| `ESTEIRA_NOTA_INDICADORES` | `1` | liga na esteira os passos em sombra: `indicadores_1`, `indicadores_2` e `indicadores_3` (extração de indicadores, ia-aurora `docs/contracts/facet-indicators-internal.md`), `calcular_notas` (notas A, C, D, F e G, sem LLM), `modelo_h` (Modelo H) e os do Modelo E; ver "Esteira de geração". Desligado (padrão), nenhum entra em `PASSOS`. Lida só do ambiente, ao importar a esteira (não de Airflow Variable): as rotas da IA só existem em dev por enquanto. Com `IA_RUBRIC_SCORE_LAMBDA`, a extração vai pela Lambda de worker com o evento `ia.facet.indicators`; o cálculo é sempre HTTP. Custo estimado: US$ 0,01 por faceta extraída, nunca medido |
| `ESTEIRA_ANALISE_MODELOS` | `a,c,d,e,f,g` | modelos em sombra cujas análises da Aurora o passo `analise` enfileira junto com as do oficial (lista separada por vírgula entre `a,c,d,e,f,g`; valor inválido é ignorado com aviso). Sem a variável (ou vazia): `a,c,d` com `ESTEIRA_NOTA_INDICADORES=1`, nenhum sem ela. Com `ESTEIRA_NOTA_INDICADORES=1` entram também os passos `etapa_1_e`, `etapa_2_e`, `etapa_3_e` (Modelo E); ver "Esteira de geração" |

## Deploy

`.github/workflows/deploy-dags.yml`:

- **pull request:** lint e testes em Python 3.11 com `apache-airflow==2.8.1` (mesma versão da imagem), incluindo carregar as DAGs pelo `DagBag`;
- **push na `main`:** os mesmos testes e, passando, `aws s3 sync` de `dags/` e `src/` para
  `s3://aurora-airflow-dags-988477085226/data-aurora/` (com `--delete`), mais `.airflowignore` e `DEPLOYED_SHA`.
  O sidecar do Airflow copia o bucket para `/opt/airflow/dags/` a cada 30 s.

Credenciais: usuário IAM `ci-auto` (o mesmo dos outros serviços), pelos secrets do repositório
`AWS_ACCESS_KEY_ID` e `AWS_SECRET_ACCESS_KEY`.

O deploy só copia código. Pacote novo em `requirements.txt` precisa entrar antes na imagem
(`iac-aurora/pipeline/docker/requirements.txt`) e ser publicado.

## Desenvolvimento

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements-dev.txt
.venv/bin/ruff check . && .venv/bin/pytest -q
```

`tests/test_dags.py` é pulado sem Airflow. Para rodar localmente, use Python 3.11 e instale
`apache-airflow==2.8.1` com o arquivo de constraints oficial (como no workflow).

## Pendências de infraestrutura (iac-aurora)

1. **Credencial do deploy:** cadastrar `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY` do `ci-auto` nos secrets deste repositório.
2. **Chave de serviço do People:** a role da task do Airflow precisa de `secretsmanager:GetSecretValue` em `grant/prod/people-provisioner`.
3. **Configuração:** `PEOPLE_API_URL` e `PEOPLE_SERVICE_KEY_SECRET_ID` no worker (env ou Airflow Variable).
4. **Chave de serviço da IA:** segredo `ia/<env>/internal-service-key`, `secretsmanager:GetSecretValue` nele para a role
   da task, e `IA_API_URL` no worker.
