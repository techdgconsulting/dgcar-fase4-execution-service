package br.com.dgcar.execution.domain;

import java.util.Objects;

/** Referência ao catálogo; preços pertencem ao Catalog. */
public record ItemDiagnostico(Tipo tipo, long referenciaId, int quantidade) {
    public enum Tipo { PECA, SERVICO }
    public ItemDiagnostico {
        Objects.requireNonNull(tipo);
        if(referenciaId<=0 || quantidade<=0)throw new IllegalArgumentException("Item de diagnóstico inválido");
    }
}
