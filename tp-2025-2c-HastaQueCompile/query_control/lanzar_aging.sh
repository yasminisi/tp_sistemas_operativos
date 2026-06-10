#!/bin/bash

# ==============================================================================
# SCRIPT PARA LANZAR SOLO LAS QUERIES DE AGING
# ==============================================================================

# Rutas (ejecutar desde la raíz del repo)
QC_BIN="./bin/query_control"
QC_CONFIG="./query.config"
PRIORIDAD=20

# Verificación
if [ ! -f "$QC_BIN" ]; then
    echo "❌ Error: No se encuentra $QC_BIN. Compila el módulo primero."
    exit 1
fi

echo "🚀 Iniciando disparo de 100 queries (25 x 4 tipos) con Prioridad $PRIORIDAD..."

for i in {1..25}
do
    # Lanzamos las 4 variantes en segundo plano
    $QC_BIN $QC_CONFIG AGING_1 $PRIORIDAD &
    $QC_BIN $QC_CONFIG AGING_2 $PRIORIDAD &
    $QC_BIN $QC_CONFIG AGING_3 $PRIORIDAD &
    $QC_BIN $QC_CONFIG AGING_4 $PRIORIDAD &
    
    # Opcional: sleep muy breve para evitar "Connection Refused" por saturación instantánea
    sleep 4
done

echo "✅ ¡Listo! Se han lanzado los 100 procesos en segundo plano."
echo "⏳ El script esperará a que terminen para no dejar procesos huérfanos..."
echo "(Puedes cancelar este script con CTRL+C si quieres liberar la terminal, los procesos seguirán corriendo)"

# Esperamos a que terminen los procesos hijos (QCs)
wait

echo "🏁 Todas las queries han finalizado."