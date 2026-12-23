# Execution Service

Em 13/12/2026, após a inclusão da saúde operacional, `mvn -B -ntp clean test` aprovou a suíte padrão com 23 testes declarados, quatro optativos ignorados e 465/511 linhas cobertas (91,00%). Essa execução não comprova os testes ignorados; o relatório local fica em `target/site/jacoco/index.html`.

O Execution Service recebe solicitações de diagnóstico da Saga do OS Service e armazena o diagnóstico em MongoDB. Os itens identificam peças ou serviços do Catalog por referência e quantidade; os preços pertencem ao Catalog.

O diagnóstico inicial pode conter apenas a observação, com `itens` omitido ou vazio, quando autorizado pelo comando do OS. Para solicitações sem essa autorização, pelo menos um item continua obrigatório. A autorização integra a validação de idempotência; consulte a ADR-111.

O Dockerfile e `k8s/deployment.yaml` preparam o serviço para o experimento no Kubernetes local, com MongoDB próprio e URIs em Secret. A API rejeitou consulta sem token e consultou o MongoDB com token de operador; os bindings de comandos estavam presentes no RabbitMQ. O servidor operacional habilitado por `EXECUTION_HEALTH_ENABLED=true` expõe `/live` e `/ready` na porta `EXECUTION_HEALTH_PORT`, padrão 8082. A prontidão inclui verificação do MongoDB e dos recursos próprios no RabbitMQ; a vida verifica as threads. Em teste no kind, a pausa do MongoDB retirou o pod de serviço e sua retomada recuperou a prontidão sem reinício. Os endpoints operacionais não têm autenticação e exigem restrições de acesso. Em 17/12/2026, a imagem construída pelo Dockerfile versionado foi implantada e a consulta autenticada foi repetida; o MongoDB de teste é efêmero. Consulte as ADRs 193 e 194.

`EXECUTION_HTTP_BIND` aceita `127.0.0.1` (padrão) ou `0.0.0.0`. A escuta ampla exige controles de acesso de rede e transporte; veja a ADR-010.

O Execution aceita `SolicitarInterrupcao` v1 para uma operação de execução e publica `ExecucaoInterrompida` v1 após interromper o registro de conclusão dessa operação. Se a execução já estiver concluída, publica `InterrupcaoRecusada` com motivo `EXECUCAO_CONCLUIDA`. O resultado e a outbox são registrados no documento MongoDB. O contrato, as retentativas e os limites para cancelamento com reservas estão nas ADRs 149 e 152 do repositório de documentação.

A solicitação é processada de forma idempotente. O registro do resultado e a intenção de publicar `DiagnosticoRegistrado` são gravados na mesma atualização do documento. O publicador entrega o evento pelo RabbitMQ com confirmação e permite reenvio; o consumidor deve tratar mensagens duplicadas. As decisões e os contratos estão na ADR-111 e em `contratos-fluxo-inicial.md` do repositório `dgcar-fase4-docs`.

O serviço também consome `SolicitarExecucao` e registra o aceite com outbox no MongoDB; `ExecucaoAceita` é publicado por RabbitMQ conforme ADR-123. O aceite registra o encaminhamento e não comprova execução dos reparos.

ATENDENTE, MECANICO e GESTOR podem consultar diagnósticos pendentes ou concluídos por OS com paginação por operação e recuperar o resultado concluído por operação, conforme a ADR-230 e o OpenAPI. O código foi compilado; a validação de comportamento com MongoDB permanece pendente.

O profissional registra a conclusão e as peças utilizadas pela API local, conforme ADR-124. A intenção de publicação é persistida separadamente; o OS consome a conclusão e coordena a conciliação do estoque e a preparação da cobrança, conforme ADR-125.

A conclusão v2 identifica peças por reserva e está desabilitada por padrão. Para validação local, a API v2 pode ser habilitada explicitamente com `EXECUTION_CONCLUSAO_V2_LOCAL=true` e `EXECUTION_HTTP_LOCAL=true`. Consulte as ADRs 129, 130 e 131.

Para compilar e executar os testes, use `mvn package` com Java 17, Maven e Docker disponível para os containers de teste. Para iniciar o processo, configure `EXECUTION_MONGO_URI`, `EXECUTION_MONGO_DATABASE` e `EXECUTION_RABBIT_URI`, e execute `java -jar target/execution-service-0.1.0-SNAPSHOT.jar`. As opções `EXECUTION_IDLE_MS`, `EXECUTION_RETRY_MS`, `EXECUTION_RETRY_MAX_MS` e `EXECUTION_CONFIRM_MS` ajustam o processamento.

Para desenvolvimento local, `EXECUTION_HTTP_LOCAL=true` habilita a API exclusivamente em `127.0.0.1`; `EXECUTION_HTTP_PORT` define a porta, padrão 8081. São obrigatórios `EXECUTION_PUBLIC_KEY_FILE` (chave pública X.509 PEM), `EXECUTION_TOKEN_ISSUER`, `EXECUTION_TOKEN_AUDIENCE` e `EXECUTION_TOKEN_KEY_ID`, alinhados ao Identity. Consulta exige token de ATENDENTE, MECANICO ou GESTOR; registro exige MECANICO ou GESTOR. O contrato está em `openapi/execution-service.yaml` e as decisões nas ADRs 116 e 121. A API não está pronta para ambiente compartilhado ou produção.

Na execução local de `mvn test` em 11/12/2026, a suíte padrão teve 17 testes executados, sem falhas, e quatro testes optativos ignorados. O JaCoCo registrou 439 de 466 linhas (94,21%) e 442 de 752 desvios (58,78%); o relatório local fica em `target/site/jacoco/index.html`. Os testes optativos não estão incluídos nessa evidência. O teste integrado entre processos OS e Execution é descrito na documentação compartilhada. O OS consulta os preços no Catalog conforme a ADR-113.

Na repetição local em 12/12/2026, a suíte padrão passou com os mesmos quatro testes optativos ignorados; o JaCoCo registrou 443 de 466 linhas (95,06%) e 444 de 752 desvios (59,04%).

Estão pendentes a conclusão da gestão da execução e sua fila, CI/CD, a preparação Kubernetes para ambientes de destino e observabilidade.

O teste opcional com Identity, Customer, Execution, OS, Catalog, Billing e emulador de pagamento percorre a abertura até `AGUARDANDO_RETIRADA`, incluindo uma recusa e uma nova tentativa aprovada. As preparações iniciais e os limites da validação estão em `dgcar-fase4-docs/validacao-integracao-diagnostico-orcamento.md`.

O cenário BDD executável está em `src/test/resources/features/pagamento_os.feature`. O runner `FluxoOsBddTest` usa Cucumber e os mesmos processos reais do teste integrado; a execução é opt-in e os comandos completos estão na documentação compartilhada. O resultado JSON é gerado em `target/cucumber/pagamento-os.json` e não comprova cobertura por serviço.
# Validação integrada do cancelamento

O cenário `FluxoCancelamentoRevisaoIntegracaoTest` cobre abertura, diagnóstico, execução, revisão de estoque, cobrança e pagamento simulado em processos locais. O comando e as limitações estão em `dgcar-fase4-docs/validacao-cancelamento-revisao-integrada.md`.

# Responsável pela execução

`PUT /v1/execucoes/{operacaoId}/responsavel` permite a MECANICO ou GESTOR atribuir o nome informado para uma execução aceita ou pausada, com `Idempotency-Key`. A atribuição e seu histórico ficam no mesmo documento MongoDB; a repetição idêntica é aceita e a reutilização conflitante é rejeitada. `GET` na mesma rota permite consulta a ATENDENTE, MECANICO e GESTOR. O `operadorId` representa quem fez a atribuição; o nome não é verificado em cadastro de profissionais. O histórico aceita até 1.000 registros por execução. Consulte a ADR-221.

`GET /v1/ordens/{osId}/execucoes` permite a ATENDENTE, MECANICO ou GESTOR descobrir as operações de execução da OS, incluindo status e nome informado. Retorna até 100 por página em ordem de UUID; quando `haMais` for verdadeiro, use o último `operacaoId` como `apos`. Uma lista vazia também pode significar que a ordem ainda não possui execução. Não há snapshot entre páginas nem comprovação de existência da OS no OS Service. Consulte a ADR-223.

`GET /v1/execucoes/fila` lista, para esses mesmos perfis, execuções com aceite publicado e estado `ACEITA` ou `PAUSADA`. Uma execução pausada aparece para acompanhamento, mas não está liberada para conclusão. A ordenação usa o instante registrado no aceite, com precisão de milissegundos e desempate por UUID; ela não representa prioridade nem reserva de trabalho. Quando `haMais` for verdadeiro, use o último `operacaoId` como cursor. A publicação do aceite não comprova que o OS já o processou. Consulte a ADR-224.

`EXECUTION_OS_SERVICE_TOKEN` habilita `GET /interno/v1/ordens/{osId}/responsavel` para o OS Service. A credencial deve ser exclusiva, com 32 a 256 caracteres alfanuméricos, `_` ou `-`, e fornecida por Secret. A consulta retorna o nome da execução aceita mais recente, ou nulo quando não houver execução ou atribuição. Transporte protegido e integração real serão validados na AWS; veja a ADR-222.

