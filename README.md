# RotaLog | Engenharia de dados para operações logísticas

**Case técnico • Databricks Free Edition • 02/12/2026**

## 1. Entendimento do problema
A RotaLog precisa consolidar eventos diários de três transportadoras, disponibilizar a situação atual e o histórico dos pedidos, medir atrasos e permitir consultas segregadas por parceiro. A solução utiliza PySpark, tabelas Delta e arquitetura medalhão no catálogo `rotalog`.

## 2. Arquitetura e processamento

```mermaid
flowchart LR
 A[JSONL no volume] --> B[Bronze: eventos brutos]
 B --> C[Silver: histórico tratado]
 C --> D[Gold: situação atual]
 D --> E[Gold: indicadores por parceiro]
```

- **Bronze:** notebook `1_ingestao_bronze`; tabela `rotalog.bronze.eventos_raw`, com conteúdo bruto, arquivo de origem e data de ingestão. Validação observada: 30 arquivos e 4.199 registros.
- **Silver:** notebook `2_tratamento_silver`; camada destinada à interpretação do JSON, normalização de campos, tratamento de registros inválidos e duplicidades, preservando histórico e rastreabilidade.
- **Gold:** notebook `3_indicadores_gold`; tabelas `rotalog.gold.situacao_atual_pedidos` e `rotalog.gold.indicadores_parceiros`. A primeira representa a situação mais recente por pedido; a segunda consolida volumes e SLA.

![Catálogo Gold](evidencias/02_catalogo_gold.jpeg)

## 3. Qualidade dos dados
A inspeção independente do ZIP fornecido identificou 4.198 linhas JSON válidas e uma inválida, 4.090 identificadores de evento distintos (108 ocorrências excedentes) e 802 registros com `vlr_frete` em vez de `valor_frete`. Recomenda-se excluir ou colocar em quarentena a linha inválida, deduplicar por `evento_id` com critério determinístico, unificar os dois campos de frete e converter datas e valores para tipos adequados. A ordem dos eventos deve usar `timestamp_evento`, não a ordem de chegada. As contagens intermediárias e o tratamento efetivamente implementado devem ser conferidos nos notebooks exportados.

## 4. Premissas e regras de negócio
- Situação atual: último evento por pedido, ordenado pelo timestamp; empates precisam de critério determinístico.
- Entregue no prazo: data da entrega menor ou igual ao prazo de entrega; fora do prazo: data posterior.
- SLA: entregues no prazo / total entregue × 100; devolvidos não integram esse denominador.
- Atraso em aberto: pedido não entregue nem devolvido, com prazo anterior à data de referência. A reprodução independente dos números observados é compatível com referência de 10/11/2026; confirmar o parâmetro no notebook.
- Para produção, usar data de referência parametrizada e fuso de negócio acordado.

Perguntas à Patrícia: qual fuso e horário de corte? Devoluções encerram o SLA? Como tratar reentregas, alterações de prazo, eventos tardios e pedidos sem prazo? Existe meta de SLA contratual por parceiro? Qual política de retenção e atualização do portal?

## 5. Resultados

| Parceiro | Pedidos | Entregues | No prazo | Entregues atrasados | Devolvidos | SLA | Atrasados em aberto |
|---|---:|---:|---:|---:|---:|---:|---:|
| via_sul | 322 | 210 | 161 | 49 | 10 | 76,67% | 11 |
| expresso_norte | 333 | 216 | 179 | 37 | 11 | 82,87% | 9 |
| rapido_centro | 316 | 197 | 154 | 43 | 14 | 78,17% | 12 |
| Total | 971 | 623 | 494 | 129 | 35 | 79,29% | 32 |

Fonte: capturas da tabela Gold; total e SLA global calculados a partir dos valores exibidos. Expresso Norte apresenta o maior SLA; Via Sul, o menor. O SLA global é ponderado pelo volume entregue.

![Volumes por parceiro](evidencias/03_indicadores.jpeg)
![SLA por parceiro](evidencias/04_sla.jpeg)

Distribuição por último evento, calculada independentemente a partir do ZIP:

| Parceiro | Criado | Coletado | Em trânsito | Saiu para entrega | Entregue | Devolvido |
|---|---:|---:|---:|---:|---:|---:|
| via_sul | 26 | 33 | 25 | 18 | 210 | 10 |
| expresso_norte | 21 | 23 | 34 | 28 | 216 | 11 |
| rapido_centro | 19 | 30 | 22 | 34 | 197 | 14 |

![Situação dos pedidos](evidencias/05_pedidos.jpeg)
![Classificação SLA](evidencias/06_status_sla.jpeg)

## 6. Orquestração e monitoramento
O Job `rotalog_pipeline` executa Bronze → Silver → Gold sequencialmente em compute serverless. A execução bem-sucedida registrada levou aproximadamente dois minutos. Foi configurado agendamento diário e envio de e-mail em sucesso e falha. O recebimento de e-mail de sucesso foi comprovado; o alerta de falha está configurado, mas não foi testado após a configuração. O histórico mostra uma falha anterior e execução posterior bem-sucedida.

![Execução](evidencias/01_pipeline.jpeg)
![Agendamento](evidencias/07_agendamento.jpeg)
![Notificações](evidencias/08_notificacoes.jpeg)
![Confirmação de sucesso](evidencias/10_email_sucesso.jpeg)

## 7. Segurança por parceiro
Proposta: utilizar Unity Catalog com grupos por transportadora, filtro de linhas por `parceiro` e acesso apenas às tabelas ou views autorizadas. Não conceder acesso direto às tabelas brutas. Validar com identidades distintas que um parceiro não consegue consultar registros de outro. A aplicação efetiva desses controles não está comprovada pelas evidências disponíveis.

## 8. Equivalência AWS (proposta, não implantada)

| Componente | Serviço AWS | Justificativa |
|---|---|---|
| Volume de entrada | Amazon S3 | Armazenamento de JSONL particionado por parceiro e data |
| Bronze/Silver/Gold | AWS Glue ETL + S3/Apache Iceberg | Transformação Spark e tabelas analíticas com evolução de esquema |
| Unity Catalog | AWS Glue Data Catalog | Metadados centralizados |
| Job | Amazon EventBridge Scheduler + AWS Step Functions | Agendamento e dependências com tratamento de falhas |
| Consultas | Amazon Athena | SQL serverless sobre as tabelas catalogadas |
| Portal | API Gateway + Lambda + Cognito | Autenticação e consultas autorizadas por identidade |
| Segregação | AWS Lake Formation + IAM | Filtros de dados por parceiro e privilégio mínimo |
| Monitoramento | CloudWatch + SNS | Logs, métricas e notificações de falhas |

O portal deve mapear a identidade autenticada ao parceiro no servidor, sem confiar em um identificador fornecido pelo cliente. Para o processamento diário, considerar reprocessamento idempotente, alarmes e controle de custos.

## 9. Reprodução no Databricks
1. Criar catálogo `rotalog`, schemas `bronze`, `silver`, `gold` e volume `rotalog.bronze.raw_files`.
2. Enviar `case_RotaLog_dados.zip` ao volume e extrair em `extraidos/`, preservando a estrutura original.
3. Importar os três notebooks exportados e ajustar caminhos se necessário.
4. Executar na ordem Bronze, Silver e Gold. Conferir contagens e resultados com as tabelas acima.
5. Criar Job com as três tarefas dependentes, agendamento diário e notificações de sucesso/falha.
6. Consultar `SELECT * FROM rotalog.gold.indicadores_parceiros` e `SELECT * FROM rotalog.gold.situacao_atual_pedidos`.

## 10. Uso de inteligência artificial e limites da solução

Durante o desenvolvimento do case, utilizei inteligência artificial principalmente como ferramenta de apoio ao aprendizado do Databricks, para compreender o funcionamento da plataforma, seus recursos e a configuração dos notebooks e do pipeline. Também recorri à IA para esclarecer dúvidas pontuais de programação, revisar trechos de código, identificar possíveis causas de erros e orientar correções. Houve ainda apoio na organização da documentação técnica.

As evidências apresentadas correspondem à implementação realizada no ambiente Databricks, com execuções e resultados observados na plataforma.

Antes da entrega, é necessário exportar os notebooks originais, confirmar as regras e contagens da camada Silver, validar o controle de acesso e publicar o repositório Git. A arquitetura AWS é uma proposta, não uma implantação. Esta documentação não substitui os notebooks executáveis.
