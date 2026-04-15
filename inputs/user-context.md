
Quero que você crie, de ponta a ponta, uma **prova de conceito em Databricks** para um cliente (Santander Brazil) focada em **monitoramento de jobs streaming** com possibilidade de integração com **ServiceNow** e **Dynatrace**. Siga as instruções abaixo com o máximo de detalhamento e automação possível.

---

## Contexto

- Cliente: **Santander Brazil**
- Objetivo de negócio: demonstrar como o Databricks pode:
  - Monitorar **jobs de Structured Streaming** (lag, throughput, falhas, etc.).
  - Centralizar observabilidade de pipelines e custos.
  - Integrar (ou pelo menos preparar a integração) com:
    - **Dynatrace** (observabilidade / APM).
    - **ServiceNow** (abertura de incidentes).
- Workspace alvo da PoC: **FEVM**  
  URL: `https://adb-7405619221628673.13.azuredatabricks.net`
- Meu papel: Delivery Solutions Architect (Databricks), preciso de algo pronto para demonstrar em cliente.

---

## Requisitos arquiteturais gerais

1. **Usar Declarative Automation Bundles (DABs)**  
   - Toda a infra da PoC deve ser definida via DABs:
     - Clusters / compute.
     - Jobs (incluindo jobs streaming).
     - Pipelines Lakeflow / DLT (se usado).
     - Objetos Unity Catalog (catálogo, schema, tabelas, conexões HTTP).
     - Dashboards / queries SQL usados na demo (se possível).
   - Estruturar o bundle com ambientes pelo menos: `dev` e `prod` (mesmo que ambos apontem para o mesmo workspace, mas já com padrão de boas práticas).

2. **GitHub (EMU)**  
   - Assuma que você pode criar um repositório público/privado no **meu GitHub de EMU**.
   - Nome sugestivo: `santander-databricks-streaming-monitoring-poc` (pode ajustar se precisar).
   - Tudo deve estar versionado nesse repositório:
     - Arquivos DAB (`databricks.yml`, `resources/*.yml`, etc.).
     - Notebooks (em formato `.py` ou `.sql`).
     - Scripts auxiliares.
     - Documentação da PoC (`README.md` e docs adicionais).

3. **Stack alvo**
   - Databricks em Azure.
   - Structured Streaming.
   - Unity Catalog habilitado.
   - Lakehouse Observability/System Tables quando fizer sentido (por ex. `system.lakeflow.jobs`, `system.billing.usage` etc.), se estiverem disponíveis no workspace.

---

## Cenário funcional da PoC

Quero que você desenhe e implemente um cenário simples, mas realista, composto por:

1. **Pipelines de streaming de exemplo**
   - Pelo menos **dois jobs de Structured Streaming**:
     1. Job A – Ingestão simples (ex.: `rate` source → transformação simples → Delta).
     2. Job B – Pipeline um pouco mais rico (por ex., simular ingestão de eventos de transações, com agregações por cliente/conta, escrita em Delta).
   - Esses jobs devem:
     - Usar **`queryName`** explícito no `writeStream` para facilitar identificação na Spark UI.
     - Gravar em tabelas Delta governadas por UC (catálogo e schema dedicados para a PoC).
     - Ter **checkpoint locations** bem definidas.
   - Use fontes que não dependam de infraestrutura externa real (ex.: `rate`, leitura de arquivos chegando em um volume, ou mock de Kafka) – a PoC precisa rodar em qualquer ambiente Databricks padrão.

2. **Camada de monitoramento de Structured Streaming**
   - Implementar uma solução padrão de monitoria de streaming usando:
     - **Spark UI – Structured Streaming tab** (baseline).
     - **`StreamingQueryListener`** (Scala ou Python) para capturar métricas de cada micro-batch:
       - `inputRowsPerSecond`
       - `processedRowsPerSecond`
       - `batchDuration`
       - métricas de backlog / offsets se fizer sentido.
     - Essas métricas devem ser:
       - Serializadas (ex.: JSON) e gravadas em uma tabela Delta de **métricas de streaming**, via:
         - `StreamingQueryListener` → sink rápido (pode ser próprio Delta via `foreachBatch` ou alternativa que não complique demais).
   - Criar pelo menos **um dashboard em Databricks SQL** (ou Lakehouse Monitoring se fizer sentido) que mostre:
     - Latência média por job.
     - Throughput.
     - Status recente (último batch, sucesso/falha).
     - Algum indicador de backlog/lag.

3. **Observabilidade de jobs/pipelines**
   - Usar **system tables / event logs** quando possível para:
     - Listar execuções de jobs (streaming e, se você criar, batch).
     - Identificar falhas recentes.
     - Correlacionar custo (opcional, se não complicar demais).
   - Incluir consultas SQL reutilizáveis e, se possível, um dashboard de “Health da plataforma Databricks” focado na PoC.

4. **Integração com ServiceNow (nível de PoC)**
   - Criar, via DAB + UC, uma **HTTP Connection** do tipo genérico (placeholder) chamada algo como `servicenow-incident-connection`.
     - Não precisa conter credenciais reais – use placeholders e documente quais campos o cliente deve preencher (URL do ServiceNow, client id/secret, etc.).
   - Criar um **notebook ou script** que demonstre:
     - Como, a partir de uma condição de alerta (por exemplo, job streaming com lag acima de X segundos ou falha consecutiva), chamar a API de incident do ServiceNow via essa connection (ou via `requests`/`http` com placeholders).
     - O corpo da requisição deve estar próximo do real (campos como `short_description`, `description`, `urgency`, etc.).
   - Esse fluxo deve ser “plugável”:
     - Ou seja, deixar claro no código onde trocar:
       - URL do ServiceNow.
       - Credenciais.
       - Campos mapeados (severity, assignment group, etc.).

5. **Integração com Dynatrace (nível de PoC)**
   - Não presuma acesso real a um tenant Dynatrace, mas:
     - Documente claramente, em um arquivo dedicado, **como conectar a PoC com Dynatrace**:
       - Opção 1: Extensão oficial **Databricks Workspace extension** (ActiveGate + system tables).
       - Opção 2: **Dynatrace OneAgent** nos clusters Databricks, coletando métricas de Spark/infra.
     - No código:
       - Prever pontos onde métricas/telemetria poderiam ser enviadas para Dynatrace (por ex. um `foreachBatch` que poderia publicar para uma API HTTP, ou comentários indicando como plugar o OneAgent).
   - O importante é que a **estrutura da PoC** deixe claro **onde** Dynatrace entra, mesmo que o envio real de dados fique documentado como passo posterior.

---

## Entregáveis esperados

Quero que você me devolva (como código/artefatos prontos):

1. **Estrutura do repositório Git**
   - Um layout sugerido, por exemplo:
     - `/.github/` (se necessário, por ex. para CI/CD com DABs).
     - `/bundles/` ou `/infra/` – arquivos DAB (`databricks.yml`, `resources/*.yml`).
     - `/notebooks/` – notebooks em `.py` ou `.sql`.
     - `/dashboards/` – JSON/YAML de dashboards SQL se você conseguir exportá-los declarativamente.
     - `/docs/` – documentação detalhada da PoC.
     - `README.md` – visão geral.

2. **Arquivos DAB completos**
   - Definição de:
     - Workspace alvo (pelo menos um target apontando para o workspace FEVM).
     - Recursos:
       - Clusters/jobs.
       - Pipelines (se usados).
       - Unity Catalog objects (catalog/schema/tables).
       - HTTP Connection placeholder para ServiceNow.
   - Incluir exemplos de comandos do `databricks bundle` para:
     - `deploy` (dev/prod).
     - `run` dos jobs críticos.

3. **Notebooks / Jobs**
   - Código completo para os jobs de Structured Streaming (Job A e Job B).
   - Código para o `StreamingQueryListener` com escrita das métricas em Delta.
   - Código/notebook de integração com ServiceNow (placeholder, mas próximo do real).
   - Scripts auxiliares (por ex. geração de dados mock).

4. **Dashboards / Queries SQL**
   - Consultas SQL para:
     - Explorar métricas de streaming.
     - Ver execuções de jobs/pipelines.
   - Se possível, definição de pelo menos um **dashboard em Databricks SQL** em formato declarativo (JSON/YAML) para ser criado/atualizado via API ou DABs (se suportado).

5. **Documentação de demonstração para o cliente**
   - Uma documentação **detalhada e passo a passo**, em Markdown, explicando:
     1. **Visão geral da PoC**: objetivos, componentes, diagrama lógico (pode ser descrito em texto).
     2. **Como implantar**:
        - Pré-requisitos (UC, permissões, CLI/DABs, etc.).
        - Passos para clonar o repositório GitHub.
        - Comandos para `databricks bundle deploy` nos diferentes targets.
     3. **Como rodar a demo ao vivo**:
        - Como iniciar os jobs streaming.
        - Como mostrar a Spark UI (Structured Streaming tab).
        - Como abrir os dashboards de métricas e explicar cada gráfico.
        - Como simular uma degradação/falha (por ex., parar um job, reduzir cluster, introduzir falha proposital) e o que o cliente deve observar.
        - Como e onde o fluxo para ServiceNow seria acionado (mesmo que a chamada real esteja stubada).
        - Como plugar Dynatrace (referenciando o doc específico).
     4. **Checklist para reunião com o cliente**:
        - Sequência sugerida de “roteiro de demo” (storytelling) em 10–20 minutos.

---

## Estilo e nível de detalhe

- Seja **muito explícito**: suponha que outra pessoa da Databricks possa rodar essa PoC sem falar comigo.
- Use **nomes de recursos** claros e alinhados ao contexto (ex.: `santander_stream_job_a`, `santander_stream_metrics`, `santander_monitoring_dashboard`).
- Comente o código quando necessário para explicar decisões (principalmente na parte de monitoramento e integrações).
- Pode sugerir ajustes de arquitetura se achar necessário, desde que mantenha o foco em:
  - Structured Streaming.
  - Monitoria/observabilidade.
  - ServiceNow / Dynatrace como destinos de incidentes/alertas.

Produza toda a saída necessária (arquivos de bundle, notebooks, exemplos de dashboards e documentação) como texto, de modo que eu possa copiar/colar no meu repositório GitHub e no workspace Databricks.
