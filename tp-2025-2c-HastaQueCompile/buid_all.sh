#!/bin/bash

for dir in master storage worker query_control
do
    echo "---- Entrando a $dir ----"
    cd "$dir" || exit
    make clean all
    cd ..
    echo "---- Salí de $dir ----"
    echo ""
done
