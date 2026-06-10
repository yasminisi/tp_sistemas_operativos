#!/bin/bash

echo "📡 Actualizando información del remoto..."
git fetch --all --prune

echo ""
echo "🔄 Comenzando actualización rama por rama..."
echo ""

# Guardamos la rama actual para volver al final
current_branch=$(git branch --show-current)

for branch in $(git for-each-ref --format='%(refname:short)' refs/heads/); do
    echo "========================================"
    echo "➡️  Cambiando a rama: $branch"
    echo "========================================"
    
    # Intentamos cambiar de rama
    if ! git checkout "$branch"; then
        echo "⚠️  No se pudo cambiar a $branch (quizás hay cambios sin commitear o conflictos)."
        echo "🚫  Se omite esta rama."
        echo ""
        continue
    fi

    # Hacemos pull con rebase para mantener historia limpia
    echo "📥  Actualizando desde origin/$branch..."
    if git pull --rebase origin "$branch"; then
        echo "✅  Rama '$branch' actualizada correctamente."
    else
        echo "⚠️  Error al actualizar '$branch'. Saltando a la siguiente."
    fi

    echo ""
done

# Volvemos a la rama original
if [ -n "$current_branch" ]; then
    echo "🔙 Volviendo a tu rama original: $current_branch"
    git checkout "$current_branch"
fi

echo ""
echo "🎉 Actualización completa de todas las ramas locales."
