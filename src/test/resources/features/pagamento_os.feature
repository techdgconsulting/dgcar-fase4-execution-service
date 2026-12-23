# language: pt
Funcionalidade: Conclusão de uma ordem de serviço com pagamento simulado
  A oficina acompanha o processo distribuído e permite uma nova tentativa
  quando o provedor simulado recusa o pagamento.

  Cenário: Pagamento recusado seguido de nova tentativa aprovada
    Dado que o cliente, o veículo e o catálogo estão disponíveis para a oficina
    Quando o atendente abre uma ordem de serviço
    E o diagnóstico é registrado e o cliente aprova o orçamento
    E o mecânico conclui o reparo e a cobrança é apurada
    Quando o pagamento simulado é recusado
    Então a ordem continua aguardando pagamento
    Quando o atendente solicita uma nova tentativa aprovada
    Então a ordem fica aguardando retirada
