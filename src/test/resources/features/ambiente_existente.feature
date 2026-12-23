# language: pt
Funcionalidade: Fluxo de ordem de serviço em ambiente existente
  Cenário: Conclusão de uma OS com pagamento simulado aprovado
    Dado que o cliente, o veículo e o catálogo estão preparados no ambiente existente
    Quando o atendente abre a OS no ambiente existente
    E o diagnóstico é aprovado e as peças são reservadas integralmente
    E o reparo é concluído e a cobrança é apurada
    Então o pagamento aprovado deixa a OS aguardando retirada
