# Trabajo Práctico de Sistemas Operativos "Master of Files"  

Master of Files es un sistema distribuido e incremental desarrollado en lenguaje C de forma exclusiva para entornos Linux. Está enfocado en la simulación de componentes centrales de un Sistema Operativo: planificación de procesos, gestión de memoria virtual paginada y administración de un File System personalizado con deduplicación de datos.

El proyecto implementa una arquitectura cliente-servidor distribuida donde múltiples procesos independientes interactúan mediante sockets, implementando protocolos de serialización propios y control de concurrencia multihilo con la librería pthread de Linux (hilos, mutexes y semáforos).

---

## 🐧 Compatibilidad del Entorno
Este sistema operativo está diseñado de forma nativa para ejecutarse únicamente en entornos Linux (probado en Ubuntu / VMs de la cátedra). Debido al uso de la biblioteca de hilos pthread nativa, llamadas al sistema de Linux, y la arquitectura de sockets, no es compatible de forma directa con Windows.

---

## 🛠️ Arquitectura del Sistema

El sistema se compone de 4 módulos principales distribuidos en red:
Query Control: El cliente emisor de consultas. Envía solicitudes de ejecución con prioridades a partir de scripts de instrucciones de manejo de archivos.
Master: El núcleo planificador encargado de la gestión, orquestación y balanceo de carga de las consultas entrantes sobre los Workers disponibles.
Worker: El nodo de cómputo ejecutor. Cuenta con una memoria interna paginada a demanda y un intérprete de instrucciones.
Storage: El servidor de almacenamiento central que simula un File System y atiende peticiones concurrentes de los Workers.

---

## 🚀 Características Técnicas Implementadas

### 1. Planificación Avanzada (Módulo Master)
Algoritmo FIFO: Asignación de consultas a los Workers por estricto orden de llegada.
Algoritmo de Prioridades con Desalojo y Aging: Planificación basada en niveles de prioridad (donde `0` es la máxima prioridad). Soporta el desalojo dinámico de Workers guardando el *Program Counter (PC)* para reanudación posterior, e incluye un mecanismo de *Aging* para evitar la inanición (*starvation*) de consultas de baja prioridad.

### 2. Memoria Virtual Paginada a Demanda (Módulo Worker)
Paginación Simple: El tamaño de página se sincroniza dinámicamente mediante un Handshake con el tamaño de bloque del Storage.
Algoritmos de Reemplazo: Gestión de marcos de memoria interna saturados mediante políticas de reemplazo de víctimas configurables por archivo de configuración: LRU (Least Recently Used) o CLOCK-M (Modificado).
Persistencia Inteligente: Ejecución implícita de operaciones `FLUSH` previas a desalojos de consultas o sentencias `COMMIT` para asegurar la consistencia de los datos.

### 3. Virtual File System con Deduplicación (Módulo Storage)
Estructura Lógica y Física Separada: Mapeo de archivos lógicos organizados mediante estructuras de subdirectorios por `File` y `Tag` que contienen enlaces lógicos (`.dat`), apuntando a un espacio aislado de bloques físicos (`/physical_blocks`).
Optimización por Deduplicación: Asociación de bloques físicos a través de un índice de hashes calculado mediante el algoritmo MD5 (128 bits). Bloques lógicos con idéntico contenido se optimizan apuntando al mismo bloque físico.
Mecanismo Copy-on-Write (CoW) Simplificado: Al inicializar o truncar un archivo, los bloques lógicos apuntan inicialmente al bloque físico de inicialización (`Bloque 0`). Las escrituras posteriores desencadenan la asignación dinámica de nuevos bloques físicos si hay múltiples referencias.
Administración de Espacio: Control riguroso de bloques mediante un mapa de bits nativo (`bitmap.bin`) resguardado estrictamente en memoria como un *bitarray*.

### 4. Concurrencia y Sincronización
Gestión de Hilos con pthread: Uso intensivo de hilos en servidores multihilo para atender conexiones concurrentes, utilizando llamadas como pthread_join para esperar su finalización o pthread_detach para liberar recursos automáticamente en hilos independientes.
Exclusión Mutua y Sincronización: Control de secciones críticas mediante variables pthread_mutex_t (mutexes) para evitar condiciones de carrera, y semáforos (sem_t) para coordinar la cola de planificación de consultas de forma segura.

---

## 📁 Estructura del Repositorio

* `/tpHastaQcompile`: Código fuente completo (`.c` y `.h`), Makefiles de compilación modular y scripts de automatización global (`build_all.sh`).
* `/queries`: Scripts y casos de prueba (ej. secuencias de comandos con instrucciones como `CREATE`, `TRUNCATE`, `WRITE`, `READ`, `FLUSH`, `COMMIT`, etc.).
* `/storage`: Directorio externo aislado y parametrizado que aloja la raíz del punto de montaje del File System (`superblock.config`, `bitmap.bin` y los directorios de datos).

---

## 🖥️ Compilación y Ejecución Individual

### Dependencias Obligatorias
* Compilador `gcc`
* Herramienta de automatización `make`
* Biblioteca de utilidades `so-commons-library` (provista por la cátedra)

### 1. Orden y Comandos de Ejecución

Debido a las dependencias de conectividad entre los procesos, los módulos deben ser inicializados estrictamente en el siguiente orden, abriendo una terminal dedicada desde la carpeta de cada módulo:

Paso 1.1: Levantar el Módulo Storage 

Es el primero que debe iniciar para quedar a la escucha de conexiones.

cd tpHastaQcompile/storage
./bin/storage [ruta_al_archivo_storage.config]

Paso 1.2: Levantar el Módulo Master

Debe estar activo antes de que los workers intenten conectarse.

cd tpHastaQcompile/master
./bin/master [ruta_al_archivo_master.config]

Paso 1.3: Levantar los Módulos Worker

cd tpHastaQcompile/worker
./bin/worker [ruta_al_archivo_worker.config] [ID_DEL_WORKER]

Paso 1.4: Lanzar una Consulta con Query Control

cd tpHastaQcompile/query_control
./bin/query [ruta_al_archivo_query.config] [nombre_archivo.query] [prioridad_numérica]
