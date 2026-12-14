# Plano — Resultados v4 no data-aurora (esteiras)

> Criado em 11/12/2026. Planos irmãos: `web-aurora/docs/plan-resultados-wireframes-v4.md` (telas, plano-guia),
> `people-aurora/docs/plan-resultados-v4.md` (`P-nn`) e `ia-aurora/docs/plan-resultados-analise-aurora.md` (`I-nn`).
>
> Itens deste plano têm código `D-nn`.

## 1. Papel deste repositório

O data-aurora não calcula resultado de ciclo e não deve passar a calcular: Aderência, People, Business, faixas e
posição ficam no People (P-06 a P-10). Aqui ficam as esteiras que alimentam esse cálculo e as que disparam a geração
da análise fora da tela.

## 2. Como está hoje

- `main` e `feat/lembrete-diario` têm só as DAGs de verificação, encerramento de coleta e lembrete de prazo.
- As esteiras de faceta estão no ramo `feat/nota-faceta-sombra`: `people_generate_facet_evidence`,
  `people_generate_facet_score` (modelo ML, sombra) e `people_generate_facet_rubric_score` (avaliador de rubrica).
  Elas leem pendências do People e gravam pelas rotas `/internal/*facet*`.
- Conferir o que está de fato implantado no Airflow de produção e levar o ramo para `main` antes de construir em cima.

## 3. O que fazer

- **D-01 · Esteiras de faceta em `main`.** Pré-requisito de tudo: a nota de faceta é a entrada do resultado oficial.
- **D-02 · Hard skill por faixa.** Estender a esteira do avaliador para chamar a classificação de faixa indicativa
  (I-06) e gravar no People (P-09).
- **D-03 · Leitura por fonte.** Se a decisão sobre "fontes divergem" exigir leitura por fonte (I-07), incluir as
  evidências do gestor (captura e validação) na entrada da esteira e gravar o resultado por fonte.
- **D-03b · Três notas acumuladas (decisão de 11/12/2026, corrigida em 14/12/2026).** Cada faceta passa a ter até
  três notas: só com as respostas do colaborador (já existe); colaborador + conversa do gestor; colaborador +
  conversa do gestor + validação do gestor. A esteira do avaliador roda uma vez por etapa, sempre com as fontes
  anteriores junto, e grava cada nota separada no People. Não existe rodada só com a fonte do gestor: na conversa
  dele o gestor pode falar da equipe de forma genérica, sem citar a pessoa. Formato em
  `people-aurora/docs/contrato-resultados-v4.md`, §2.1 (`stageScores`).
- **D-04 · Recalcular ao desconsiderar evidência.** Quando o RH desconsidera ou retorna uma evidência, a faceta
  afetada volta para a fila do avaliador; ao gravar a nota nova, o People recalcula o resultado (P-11). Definir se
  isso é esteira periódica ou disparo imediato; a tela espera "resultado reprocessado" logo após a ação.
- **D-05 · Disparo da análise por pessoa.** Nova esteira `people_generate_result_analysis`: para cada pessoa com
  resultado oficial novo ou alterado e análise vencida (P-16), pedir a geração à IA (I-09). Mesmo padrão das
  esteiras de faceta: pendências no People, lote, teto de custo por rodada.
- **D-06 · Disparo da Minha Evolução.** Ao liberar o feedback, gerar a leitura do colaborador (I-13) antes de o
  e-mail de liberação sair, ou marcar a tela como "em preparação" até ficar pronta.
- **D-07 · Custo.** Reaproveitar o teto de custo por rodada do avaliador para as esteiras novas e registrar o
  consumo por tipo de geração.

## 4. Ordem

1. D-01.
2. D-05 junto com a primeira versão da análise por pessoa.
3. D-04, D-02 e D-03 conforme as decisões do People e da IA.
4. D-06 com a Minha Evolução.

## 5. Ponto em aberto

As visões de ciclo (Visão geral, Entre competências) e Entre pessoas são geradas sob demanda pela tela; não
precisam de esteira, a menos que o tempo de geração peça pré-cálculo ao encerrar a coleta.

## Andamento — Fase 4 (esteira)

14/12/2026. Esteira da nota em três etapas (D-03; `ia-aurora/docs/plan-nota-tres-etapas.md`, Fase 4; contrato
`ia-aurora/docs/contracts/facet-rubric-score-stages.md` §4) na branch local `feat/nota-tres-etapas` (base
`feat/nota-faceta-sombra`), sem commit, para revisão:

- DAG nova `people_generate_facet_rubric_stages`, disparada pelo Dataset da etapa 1: `ler_gestor` → `etapa_2` →
  `etapa_3`. A DAG da etapa 1 não mudou.
- Teto de custo da execução inteira (cada passo recebe o que sobrou), `dry_run` que só lista e conta, invocação
  direta da IA pela mesma Lambda de worker (`ia.manager.reading` e `ia.facet.rubric_score` com `stage`).
- Testes de unidade com People e IA falsos; nunca rodou no Airflow nem contra dev.
- Em aberto no contrato: rota de versão da leitura do gestor e versão do avaliador por etapa (a DAG chama
  `.../manager-reading/version` e `.../facet-rubric-score/version?stage=`), formato da resposta dos pendentes da
  leitura e código do 409 do PUT dela.
