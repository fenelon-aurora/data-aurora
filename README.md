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
| `people_close_expired_collections` | 1x por dia, 00:05 de Brasília (`5 3 * * *` UTC). Todo prazo termina às 23:59:59 de Brasília, então só vence algo à meia-noite; retentativa a cada 10 min | Chama `POST /internal/cycles/close-expired-collections` do People (fase 3 de `people-aurora/docs/plan-prazo-encerramento-ciclo.md`). Erro de configuração falha na hora, sem retentativa |
| `people_send_deadline_reminders` | 1x por dia, 09:00 de Brasília (`0 12 * * *` UTC); 1 retentativa em 10 min | Chama `POST /internal/cycles/send-deadline-reminders` do People: lembrete (e-mails E-08/E-09) a quem não concluiu a conversa, nos ciclos em coleta cujo prazo cai daqui a até 3 dias de calendário (param `days_before`). Um envio por prazo, marcado no log do ciclo; prorrogar gera novo lembrete. `dry_run` só lista |
| `people_generate_facet_evidence` | 1x por dia, 00:35 de Brasília (`35 3 * * *` UTC), 30 min depois do encerramento; nasce pausada | Evidência por faceta (F6 de `ia-aurora/docs/plan-evidencias-por-faceta-dag.md`, contrato `ia-aurora/docs/contracts/facet-evidence-internal.md`): versão na IA → pendentes no People → por conversa, entrada → IA → `PUT`. Parâmetros `cycle_id`, `dry_run`, `limite` (1–500, padrão 50). Erro numa conversa não para as outras; para a execução: versão da IA mudou no meio (409), chave recusada (401/403) ou todas as conversas falharam. Publica o Dataset `aurora://people/facet_evidence` |
| `people_generate_facet_rubric_stages` | Dataset `aurora://people/facet_rubric_score` (depois de cada execução bem-sucedida da etapa 1, `people_generate_facet_rubric_score`); nasce pausada; 1 retentativa em 10 min | Nota da faceta em três etapas (Fase 4 de `ia-aurora/docs/plan-nota-tres-etapas.md`, contrato `ia-aurora/docs/contracts/facet-rubric-score-stages.md`): `ler_gestor` (pendentes `GET /internal/manager-readings/pending` → entrada → IA `ia.manager.reading` → `PUT .../manager-reading`) → `etapa_2` → `etapa_3` (rotas do avaliador com `stage`; 409 `not_eligible` na entrada = nada a fazer). Parâmetros `cycle_id`, `dry_run` (só lista e conta), `limite` (por passo), `teto_custo_usd` (da execução inteira: cada passo recebe o que sobrou). Publica `aurora://people/facet_rubric_stages`. Último passo `analise` (Análise da Aurora por pessoa, regra `all_done`: roda mesmo com passo anterior sem trabalho ou em falha; enfileira só com `cycle_id`). E-mail de sucesso só no fim, com os quatro passos |
| `people_generate_result_analysis` | manual (reexecução); nasce pausada; 1 retentativa em 10 min | Análise da Aurora por pessoa (D-05 de `docs/plan-resultados-v4.md`, contrato `people-aurora/docs/contrato-resultados-v4.md` §3.3 a §3.5). Notas e análises são geradas em segundo plano quando a coleta do ciclo fecha (que é também a liberação dos resultados): a rotina é o passo `analise` no fim de `people_generate_facet_rubric_stages`; esta DAG é para rodar de novo à mão. Com `cycle_id`: `POST /internal/cycles/:id/result-analyses/enqueue` (enfileira as análises ausentes ou vencidas; 404/405/501 = rota ainda não publicada, segue com a fila) → fila `GET /internal/result-analyses/pending` → por pedido, entrada → IA (`ia.result.analysis` pela Lambda de `IA_RUBRIC_SCORE_LAMBDA`, ou HTTP) → `PUT` (`ready` ou `failed`). Sem `cycle_id` ou em `dry_run` não enfileira: só o que já está na fila. Parâmetros `cycle_id`, `user_ids`, `retry_failed` (reenfileira também as que falharam), `dry_run`, `limite`, `teto_custo_usd` (US$ 0,15 por pessoa, estimativa não medida). A fila não filtra: ciclo e pessoas são filtrados na esteira. Fora do Airflow: passo `analise` de `scripts/rodar_etapas_local.py` |

Toda DAG: `catchup=False`, `max_active_runs=1`, tag `data-aurora`.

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
