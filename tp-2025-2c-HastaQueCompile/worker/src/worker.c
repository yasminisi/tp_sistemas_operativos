#include <utils/utilsWorker.h>

// ejecutar con ./bin/worker worker1.config 1

int main(int argc, char* argv[]){
    if (argc < 3) {
        printf("Uso: %s [archivo_config] [worker_id]\n", argv[0]);
        return EXIT_FAILURE;
    }
    path = realpath(".", NULL);
    config_file = argv[1];
    identificador = argv[2];
    iniciar_parametros_globales(identificador);
    log_debug(logger_worker, "Iniciando conexion modulos.");
    iniciar_conexion_modulos();
    log_debug(logger_worker, "Ejecutando memoria_init().");
    memoria_init(); // LO COMENTO XQ DA FLOATING POINT EXCEPTION.
    pthread_t hilo_procesamientoQueries;
    log_debug(logger_worker, "Iniciando query interpreter.");
	pthread_create(&hilo_procesamientoQueries, NULL, (void*)query_interpreter, NULL);
    pthread_join(hilo_procesamientoQueries, NULL);
    liberar_recursos_worker();
    return EXIT_SUCCESS;
}


/* PARAMETROS */
void iniciar_parametros_globales(char* identificador)
{
    char* archivo_config_worker = string_new();

    string_append(&archivo_config_worker, "./");
    string_append(&archivo_config_worker, config_file);

    worker_config = config_create(archivo_config_worker);

    ip_master = config_get_string_value(worker_config, "IP_MASTER");
    puerto_master = config_get_string_value(worker_config, "PUERTO_MASTER");
    ip_storage = config_get_string_value(worker_config, "IP_STORAGE");
    puerto_storage = config_get_string_value(worker_config, "PUERTO_STORAGE");
    tam_memoria = config_get_int_value(worker_config, "TAM_MEMORIA");
    retardo_memoria = config_get_int_value(worker_config, "RETARDO_MEMORIA");
    algoritmo_reemplazo = config_get_string_value(worker_config, "ALGORITMO_REEMPLAZO");
    path_queries = config_get_string_value(worker_config, "PATH_QUERIES");
    log_level = config_get_string_value(worker_config, "LOG_LEVEL");

    char* nombre_worker = string_new();
    string_append(&nombre_worker, "worker");
    string_append(&nombre_worker, identificador);

    char* archivo_logger_obligatorio = string_new();
    string_append(&archivo_logger_obligatorio, nombre_worker);
    string_append(&archivo_logger_obligatorio, "_log_obligatorio.log");

    char* nombre_worker_dup = string_duplicate(nombre_worker);
    string_append(&nombre_worker, "_logs.log");

    logger_worker = log_create(nombre_worker, nombre_worker_dup, 1, log_level_from_string(log_level));
    logger_obligatorio_worker = log_create(archivo_logger_obligatorio, nombre_worker, 1, log_level_from_string(log_level));

    free(archivo_logger_obligatorio);
    free(nombre_worker);
    free(nombre_worker_dup);
    free(archivo_config_worker);

    queries = dictionary_create();
    flushes = dictionary_create();

    log_info(logger_worker, "Iniciando Worker ID: %s", identificador);
}


/* COMUNICACIONES */
void iniciar_conexion_modulos()
{
    pthread_t hilo_master, hilo_storage;
    
	pthread_create(&hilo_master, NULL, (void*)canal_master, NULL);
    pthread_create(&hilo_storage, NULL, (void*)canal_storage, NULL);

    pthread_join(hilo_master, NULL);
    pthread_join(hilo_storage, NULL);
}

void* canal_master(void* arg)
{   
    log_info(logger_worker, "Puerto master: %s", puerto_master);
    
    fd_conexion_con_server_master = crear_conexion(ip_master, puerto_master, logger_worker, "MASTER");
    free(puerto_master);

    if (fd_conexion_con_server_master < 0) {
        log_error(logger_worker, "Error al conectar con Master");
        close(fd_conexion_con_server_master);
        return NULL;
    }

    // Handshake con Master y envío de ID
    if (!realizar_handshake_master()) {
        log_error(logger_worker, "Error en handshake con Master");
        close(fd_conexion_con_server_storage);
        close(fd_conexion_con_server_master);
        return NULL;
    }
    return NULL;
}

void* canal_storage(void* arg)
{
    log_info(logger_worker, "Puerto storage: %s", puerto_storage);
    
    fd_conexion_con_server_storage = crear_conexion(ip_storage, puerto_storage, logger_worker, "STORAGE");
    free(puerto_storage);

    if (fd_conexion_con_server_storage < 0) {
        log_error(logger_worker, "Error al conectar con Storage");
        return NULL;
    }

    // Handshake con Storage
    if (!realizar_handshake_storage()) {
        log_error(logger_worker, "Error en handshake con Storage");
        close(fd_conexion_con_server_storage);
        return NULL;
    }

    log_debug(logger_worker, "Esperando tamaño de página de Storage...");
    enviarPaqueteStorage(TAM_BLOQUE, NULL, NULL, NULL);
    recv(fd_conexion_con_server_storage, &(tam_pags), sizeof(int), MSG_WAITALL);
    log_info(logger_worker, "Tamaño de página recibido de Storage: %zu bytes", tam_pags);

    return NULL;
}


/* ESTRUCTURA MEMORIA INTERNA */
void memoria_init() {
    g_memoria = malloc(sizeof(t_memoria_manager));

    // 1. Cargar configuración
    g_memoria->tam_memoria = tam_memoria;
    g_memoria->algoritmo_reemplazo = strdup(algoritmo_reemplazo);
    g_memoria->retardo_memoria = retardo_memoria;

    // 2. Usar el tamaño de bloque del Storage como tamaño de página
    g_memoria->tam_pagina = tam_pags;
    g_memoria->cantidad_marcos = g_memoria->tam_memoria / g_memoria->tam_pagina;
    g_memoria->cantidad_paginas = g_memoria->tam_memoria / g_memoria->tam_pagina;

    // 3. Alojar la memoria principal y la tabla de marcos y la tabla de páginas
    g_memoria->espacio_usuario = malloc(sizeof(t_pte) * g_memoria->tam_memoria);
    g_memoria->tabla_de_marcos = malloc(sizeof(t_frame) * g_memoria->cantidad_marcos);
    g_memoria->tabla_de_paginas = malloc(sizeof(t_pte) * g_memoria->cantidad_paginas);
    tablas_de_paginas = dictionary_create();

    // 4. Inicializar la tabla de marcos
    for (int i = 0; i < g_memoria->cantidad_marcos; i++) {
        g_memoria->tabla_de_marcos[i].libre = true;
        g_memoria->tabla_de_marcos[i].numero_pagina = -1;
    }

    // 5. Inicializar tabla de páginas
    for (int i = 0; i < g_memoria->cantidad_paginas; i++) {
        g_memoria->tabla_de_paginas[i].bit_uso = false;
        g_memoria->tabla_de_paginas[i].bit_modificado = false;
        g_memoria->tabla_de_paginas[i].timestamp_lru = 0;
        g_memoria->tabla_de_paginas[i].file_tag = NULL;
        g_memoria->tabla_de_paginas[i].numero_marco = -1;
        g_memoria->tabla_de_paginas[i].numero_pagina = -1;
        g_memoria->tabla_de_paginas[i].posicion_en_tabla = i;
    }

    // 6. Inicializar puntero para CLOCK
    g_memoria->puntero_clock = 0;

    log_info(logger_worker, "Módulo de Memoria inicializado. Tamaño: %d bytes, Páginas: %d x %d bytes",
             g_memoria->tam_memoria, g_memoria->cantidad_marcos, g_memoria->tam_pagina);
}


/* Query Interpreter */
void query_interpreter()
{
    while (!ciclo)
    {
        query = NULL;
        query = (queries_specs*)recibirPaqueteMaster(fd_conexion_con_server_master);
        
        if (!query)
            break; 
        
        log_debug(logger_worker, "- Se recibió el path: %s", query->path_query);
        log_debug(logger_worker, "- Se recibió el QID: %d", query->query_id);
        log_debug(logger_worker, "- Se recibió el PC: %d", query->pc);
        log_info(logger_obligatorio_worker, "## Query %d: Se recibe la Query. El path de operaciones es: %s", query->query_id, query->path_query);

        log_debug(logger_worker, "Cargando instrucciones de la Query en el diccionario de Queries.");
        manipulacion_de_query(query);
        t_list* instrucciones = dictionary_get(queries, query->path_query);

        if (!instrucciones){
            log_error(logger_worker, "No se encontraron instrucciones para %s. Posible error de path o de lectura.", query->path_query);
            free(query->path_query);
            free(query);
            continue;
        }

        ciclo = 1;
        while (ciclo)
        {
            if (query->pc >= list_size(instrucciones)) {
                // Se acabó la lista de instrucciones sin un END explícito o línea final vacía
                ciclo = 0;
                enviarPaqueteMaster(END_QUERY, query, NULL, NULL);
                log_info(logger_obligatorio_worker,"## Query %d: - Instrucción realizada: END (implícito)", query->query_id);
                break;
            }

            char* commandLine = list_get(instrucciones, query->pc);
            
            // Validación 1: Línea vacía o nula
            if (!commandLine || string_is_empty(commandLine) || strcmp(commandLine, "\n") == 0) {
                query->pc++;
                continue;
            }

            char** cmd = string_split(commandLine, " ");
            
            // Validación 2: Array nulo o comando vacío
            if (!cmd || !cmd[0]) {
                if(cmd) string_array_destroy(cmd);
                query->pc++;
                continue;
            }

            instruction_code instr_code = getInstructionCode(cmd[0]);
            
            switch (instr_code)
            {
                case CREATEE:
                    log_warning(logger_worker, "Ejecutando CREATE.");
                    ejecutar_create(cmd[1]);
                    query->pc++;
                    chequeoDesalojo(cmd[1]);
                    break;
                case TRUNCATEE:
                    log_warning(logger_worker, "Ejecutando TRUNCATE.");
                    ejecutar_truncate(cmd[1], cmd[2]);
                    log_info(logger_obligatorio_worker,"## Query %d: - Instrucción realizada: TRUNCATE", query->query_id);
                    query->pc++;
                    chequeoDesalojo(cmd[1]);
                    break;
                case WRITEE:
                    log_warning(logger_worker, "Ejecutando WRITE.");
                    memoria_escribir(cmd[1], cmd[2], cmd[3]);
                    log_info(logger_obligatorio_worker,"## Query %d: - Instrucción realizada: WRITE", query->query_id);
                    query->pc++;
                    log_warning(logger_worker, "OK");
                    chequeoDesalojo(cmd[1]);
                    break;
                case READD:
                    log_warning(logger_worker, "Ejecutando READ.");
                    // Validación extra para READ: asegurar que vengan 4 argumentos (READ FILE DIR TAM)
                    if (cmd[1] && cmd[2] && cmd[3]) {
                        memoria_leer(cmd[1], cmd[2], cmd[3]);
                        log_info(logger_obligatorio_worker,"## Query %d: - Instrucción realizada: READ", query->query_id);
                        chequeoDesalojo(cmd[1]);
                    } else {
                        log_error(logger_worker, "Instrucción READ mal formada: faltan argumentos.");
                    }
                    query->pc++;
                    break;
                case TAGG:
                    log_warning(logger_worker, "Ejecutando TAG.");
                    ejecutar_tag(cmd[1], cmd[2]);
                    log_info(logger_obligatorio_worker,"## Query %d: - Instrucción realizada: TAG", query->query_id);  
                    query->pc++;
                    chequeoDesalojo(cmd[1]);
                    break;
                case COMMITT:
                    log_warning(logger_worker, "Ejecutando COMMIT.");
                    ejecutar_commit(cmd[1]);
                    log_info(logger_obligatorio_worker,"## Query %d: - Instrucción realizada: COMMIT", query->query_id);
                    query->pc++;
                    chequeoDesalojo(cmd[1]);
                    break;
                case FLUSHH:
                    log_warning(logger_worker, "Ejecutando FLUSH.");
                    memoria_flush(cmd[1]);
                    log_info(logger_obligatorio_worker,"## Query %d: - Instrucción realizada: FLUSH", query->query_id);
                    query->pc++;
                    chequeoDesalojo(cmd[1]);
                    break;
                case DELETEE:
                    log_warning(logger_worker, "Ejecutando DELETE.");
                    ejecutar_delete(cmd[1]);
                    log_info(logger_obligatorio_worker,"## Query %d: - Instrucción realizada: DELETE", query->query_id);
                    query->pc++;
                    // OJO: Si borramos, chequeoDesalojo puede fallar si busca la tabla. 
                    // Pasamos NULL o manejamos en chequeoDesalojo que no exista la tabla.
                    chequeoDesalojo(cmd[1]); 
                    break;
                case ENDD:
                    log_warning(logger_worker, "Ejecutando END.");
                    ciclo = 0;
                    enviarPaqueteMaster(END_QUERY, query, NULL, NULL);
                    log_info(logger_obligatorio_worker,"## Query %d: - Instrucción realizada: END", query->query_id);
                    break;
                default:
                    log_error(logger_worker, "Instrucción desconocida: %s", cmd[0]);
                    query->pc++; 
                    break;
            }

            if (hayError)
            {
                ciclo = 0;
                enviarPaqueteMaster(ERROR_QUERY, query, NULL, NULL);
                errorCode = 0;
                hayError = false;
                log_info(logger_obligatorio_worker,"## Query %d: - Se envió error a Master, terminando ejecución de la query.", query->query_id);
            }
            string_array_destroy(cmd);
        }

        free(query);
    }
}

void manipulacion_de_query(queries_specs* query)
{
    char* path_a_query = string_new();
    string_append(&path_a_query, path_queries);
    string_append(&path_a_query, "/");
    string_append(&path_a_query, query->path_query);

    FILE* file = fopen(path_a_query, "r");
    if (!file)
    {
        log_error(logger_worker, "Error al abrir archivo de query: %s (%s)", query->path_query, strerror(errno));
        return;
    }
    t_list* instrucciones = list_create();
    char* linea = NULL;
    size_t len = 0;
    ssize_t read;

    while ((read = getline(&linea, &len, file)) != -1)
    {
        // quitar salto de línea
        if (linea[read - 1] == '\n') linea[read - 1] = '\0';
        list_add(instrucciones, string_duplicate(linea));
    }

    free(linea);
    fclose(file);

    // guardar en el diccionario global
    dictionary_put(queries, string_duplicate(query->path_query), instrucciones);
    log_debug(logger_worker, "Query cargada correctamente: %s con %d instrucciones.", query->path_query, list_size(instrucciones));
    
    free(path_a_query);
    
    return;
}


/* INSTRUCCIONES */
void ejecutar_create(char* filetag)
{
    if(recibir_ErrorCode(CREATE, filetag, NULL) < 1) return;
    t_list* tabla_paginas = list_create();
    dictionary_put(tablas_de_paginas, string_duplicate(filetag), tabla_paginas);
    log_info(logger_worker, "Tabla de páginas creada para '%s'.", filetag);
    log_info(logger_obligatorio_worker,"## Query %d: - Instrucción realizada: CREATE", query->query_id);                    
    return;
}

void ejecutar_truncate(char* filetag, char* tamanio_nuevo)
{   
    log_info(logger_worker, "tamaño nuevo %s", tamanio_nuevo);
    if(recibir_ErrorCode(TRUNCATE, filetag, tamanio_nuevo) < 1) return;
    log_info(logger_obligatorio_worker,"## Query %d: - Instrucción realizada: TRUNCATE", query->query_id);
    return;                      
}

void memoria_escribir(char* file_tag, char* dlogica, char* dato)
{
    int direccion_logica_inicial = atoi(dlogica);
    char* puntero_dato = dato;

 
    int bytes_a_escribir = strlen(dato) + 1; // +1 para el '\0'
    int bytes_escritos = 0;
    
    int numero_marco, offset_en_pagina;
    
    log_info(logger_worker, "Iniciando escritura en %s. Dirección lógica: %d, Tamaño: %d bytes.", file_tag, direccion_logica_inicial, bytes_a_escribir);
    
    while (bytes_escritos < bytes_a_escribir)
    {
        int direccion_logica_actual = direccion_logica_inicial + bytes_escritos;
        
        void* ptr_pagina_fisica = traducir_y_obtener_puntero(file_tag, direccion_logica_actual, &numero_marco, &offset_en_pagina);

        if(ptr_pagina_fisica == NULL) {
            return;
        }
        
        int pagina_a_escribir = g_memoria->tabla_de_marcos[numero_marco].numero_pagina;
        if (pagina_a_escribir != -1) {
             g_memoria->tabla_de_paginas[pagina_a_escribir].bit_modificado = true;
        }

        // Calculamos cuántos bytes podemos escribir en el marco actual
        int bytes_restantes_en_pagina = g_memoria->tam_pagina - offset_en_pagina;
        int bytes_a_copiar_ahora = (bytes_a_escribir - bytes_escritos < bytes_restantes_en_pagina) ? (bytes_a_escribir - bytes_escritos) : bytes_restantes_en_pagina;

        // Guardar la porción a escribir para el log
        char* dato_a_escribir = malloc(bytes_a_copiar_ahora + 1);
        memcpy(dato_a_escribir, puntero_dato, bytes_a_copiar_ahora);
        dato_a_escribir[bytes_a_copiar_ahora] = '\0';

        // Copia real a la memoria física
        memcpy(ptr_pagina_fisica, puntero_dato, bytes_a_copiar_ahora);

        bytes_escritos += bytes_a_copiar_ahora;
        puntero_dato += bytes_a_copiar_ahora;

        char* direccion_fisica = concatenar_numeros(numero_marco, offset_en_pagina);

        // Log obligatorio por cada porción escrita
        log_info(logger_obligatorio_worker, "Query %d: Acción: ESCRITURA - Dirección Física: %s - Valor: %s", query->query_id, direccion_fisica, dato_a_escribir);
        
        free(direccion_fisica);
        free(dato_a_escribir);
    }
    return;
}

void memoria_leer(char* file_tag, char* dlogica, char* tamanio)
{
    int direccion_logica_inicial = atoi(dlogica);
    int bytes_a_leer = atoi(tamanio);
    
    char* buffer_resultado = malloc(bytes_a_leer + 1);

    int bytes_leidos = 0, numero_marco, offset_en_pagina;
    
    log_info(logger_worker, "Iniciando lectura en %s. Dirección lógica: %d.", file_tag, direccion_logica_inicial);
    
    while (bytes_leidos < bytes_a_leer)
    {
        int direccion_logica_actual = direccion_logica_inicial + bytes_leidos;

        void* ptr_pagina_fisica = traducir_y_obtener_puntero(file_tag, direccion_logica_actual, &numero_marco, &offset_en_pagina);

        if(ptr_pagina_fisica == NULL) {
            return;
        }

        int bytes_restantes_en_pagina = g_memoria->tam_pagina - offset_en_pagina;
        int bytes_a_leer_ahora = (bytes_a_leer - bytes_leidos < bytes_restantes_en_pagina) ? (bytes_a_leer - bytes_leidos) : bytes_restantes_en_pagina;
        
        memcpy(buffer_resultado + bytes_leidos, ptr_pagina_fisica, bytes_a_leer_ahora);
        bytes_leidos += bytes_a_leer_ahora;
        
        char* direccion_fisica = concatenar_numeros(numero_marco, offset_en_pagina);

        char* dato_leido = malloc(bytes_a_leer_ahora + 1);
        memcpy(dato_leido, buffer_resultado + (bytes_leidos - bytes_a_leer_ahora), bytes_a_leer_ahora);
        dato_leido[bytes_a_leer_ahora] = '\0';

        log_info(logger_obligatorio_worker, "Query %d: Acción: Lectura - Dirección Física: %s - Valor: %s", query->query_id, direccion_fisica, dato_leido);
        log_info(logger_obligatorio_worker,"## Query %d: - Instrucción realizada: READ", query->query_id);

        free(direccion_fisica);
        free(dato_leido);
    }
    
    buffer_resultado[bytes_leidos] = '\0';
    log_debug(logger_worker, "Enviando lectura a Master: file_tag=%s contenido=%s", file_tag, buffer_resultado);
    enviarPaqueteMaster(LECTURA, file_tag, buffer_resultado, NULL);
    free(buffer_resultado);

    return;
}

void ejecutar_tag(char* filetag_origen, char* filetag_destino)
{
    enviarPaqueteStorage(TAG, filetag_origen, filetag_destino, NULL);
    
    int recibido = recibir_int(fd_conexion_con_server_storage, logger_worker);
    errorCode = recibido;

    if (errorCode < 1) {
        hayError = true;
        log_error(logger_worker, "Error en TAG para '%s'. Código de error: %s", filetag_origen, tipoDeError(errorCode));
        return;
    }
    
    t_list* tabla_paginas = list_create();
    dictionary_put(tablas_de_paginas, string_duplicate(filetag_destino), tabla_paginas);
    log_info(logger_worker, "Tabla de páginas creada para '%s'.", filetag_destino);
    log_info(logger_obligatorio_worker,"## Query %d: - Instrucción realizada: TAG", query->query_id);

    return;
}
void ejecutar_commit(char* filetag)
{   
   /* if(!dictionary_has_key(flushes, filetag)) return;

    int* contador = (int*) dictionary_get(flushes, filetag);

    if(*contador == 0){
        log_info(logger_worker, "No hay un flush previo, no se hace nada");
        return;
    } else {
        (*contador)--;
    }*/

    log_info(logger_worker, "Iniciando FLUSH PREVIO (implícito) para el archivo '%s'.", filetag);

    t_list* tabla_paginas = (t_list*)dictionary_get(tablas_de_paginas, filetag);
    int cantidad_paginas = list_size(tabla_paginas);

    for (int i = 0; i < cantidad_paginas; i++) {
        t_pte* entrada_pagina = (t_pte*)list_get(tabla_paginas, i);

        if (entrada_pagina->presente && entrada_pagina->bit_modificado) {
            void* destino_pagina = malloc(g_memoria->tam_pagina);
            int numero_marco = entrada_pagina->numero_marco;
            void* origen_pagina = g_memoria->espacio_usuario + (numero_marco * g_memoria->tam_pagina);

            memcpy(destino_pagina, origen_pagina, g_memoria->tam_pagina);

            enviarPaqueteStorage(WRITE, filetag, &(entrada_pagina->numero_pagina), destino_pagina);

            errorCode = recibir_int(fd_conexion_con_server_storage, logger_worker);        
            if (errorCode < 1){
                hayError = true;
                log_error(logger_worker, "Error en Storage durante Flush. Código de error: %s", tipoDeError(errorCode));
                free(destino_pagina);
                return;
            } else {
                hayError = false;
                entrada_pagina->bit_modificado = false; 
            }

            free(destino_pagina);
        }
    }

    if(recibir_ErrorCode(COMMIT, filetag, NULL) < 1) return;

    log_info(logger_worker, "## Query %d: Se ejecutó COMMIT para el archivo '%s'.", query->query_id, filetag);
    log_info(logger_obligatorio_worker,"## Query %d: - Instrucción realizada: COMMIT", query->query_id); 
}

void memoria_flush(char* file_tag)
{
    if(recibir_ErrorCode(FLUSH, file_tag, NULL) < 1) return;
        t_list* tabla_paginas = (t_list*)dictionary_get(tablas_de_paginas, file_tag);
    int cantidad_paginas = list_size(tabla_paginas);

    for (int i = 0; i < cantidad_paginas; i++) {
        t_pte* entrada_pagina = (t_pte*)list_get(tabla_paginas, i);

        if (entrada_pagina->presente && entrada_pagina->bit_modificado) {
            void* destino_pagina = malloc(g_memoria->tam_pagina);
            int numero_marco = entrada_pagina->numero_marco;
            void* origen_pagina = g_memoria->espacio_usuario + (numero_marco * g_memoria->tam_pagina);

            memcpy(destino_pagina, origen_pagina, g_memoria->tam_pagina);

            enviarPaqueteStorage(WRITE, file_tag, &(entrada_pagina->numero_pagina), destino_pagina);

            errorCode = recibir_int(fd_conexion_con_server_storage, logger_worker);        
            if (errorCode < 1){
                hayError = true;
                log_error(logger_worker, "Error en Storage durante Flush. Código de error: %s", tipoDeError(errorCode));
                free(destino_pagina);
                return;
            } else {
                hayError = false;
                entrada_pagina->bit_modificado = false; 
            }

            free(destino_pagina);
        }
    }
    guardar_flush(file_tag);
    log_info(logger_obligatorio_worker,"## Query %d: - Instrucción realizada: FLUSH", query->query_id);
}

void ejecutar_delete(char* filetag)
{
    if(recibir_ErrorCode(DELETE, filetag, NULL) < 1) return;

    t_list* tabla_paginas = (t_list*) dictionary_remove(tablas_de_paginas, filetag);

    for(int i = 0; i < list_size(tabla_paginas); i++){
        t_pte* entrada_pagina = (t_pte*)list_remove(tabla_paginas, i);
        int numero_marco = entrada_pagina->numero_marco;
        g_memoria->tabla_de_marcos[numero_marco].libre = true;
        g_memoria->tabla_de_marcos[numero_marco].numero_pagina = -1;

        entrada_pagina->bit_uso = false;
        entrada_pagina->bit_modificado = false;
        entrada_pagina->timestamp_lru = 0;
        entrada_pagina->file_tag = NULL;
        entrada_pagina->numero_marco = -1;
        entrada_pagina->numero_pagina = -1;
    }

    log_info(logger_obligatorio_worker,"## Query %d: - Instrucción realizada: DELETE", query->query_id);
    return;                
}


/* FUNCIONES DE MEMORIA INTERNA */
void* traducir_y_obtener_puntero(char* file_tag, int direccion_logica, int* numero_marco, int* offset_en_pagina)
{
    char** valores = string_split(file_tag, ":");

    int numero_pagina = direccion_logica / g_memoria->tam_pagina;
    int offset = direccion_logica % g_memoria->tam_pagina;

    t_list* tabla_paginas = (t_list*)dictionary_get(tablas_de_paginas, file_tag);

    if (tabla_paginas == NULL) {
        tabla_paginas = list_create();
        dictionary_put(tablas_de_paginas, string_duplicate(file_tag), tabla_paginas);
        log_info(logger_worker, "Tabla de páginas creada dinámicamente para '%s'.", file_tag);
    }

    t_pte* entrada_pagina = NULL;
    if(!(tabla_paginas->head == NULL)){
        for (int i = 0; i < list_size(tabla_paginas); i++){
            t_pte* aux = (t_pte*) list_get(tabla_paginas, i);
            if(aux->numero_pagina == numero_pagina){
                entrada_pagina = aux;
                break;
            }
        }
    }

    if(entrada_pagina == NULL)
    {
        log_info(logger_obligatorio_worker, "Query %d: - Memoria Miss - File: %s - Tag: %s - Pagina: %d", query->query_id, valores[0], valores[1], numero_pagina);

        // Solicitar a Storage y recibir la página en un solo paso
        void* datos_storage = NULL; int data_size = 0;
        if (!solicitar_read_pagina(file_tag, numero_pagina, &datos_storage, &data_size)) {
            log_info(logger_worker, "Página (%s, P%d) no existente en Storage o error de recepción.", file_tag, numero_pagina);
            return NULL;
        }


        log_info(logger_worker, "Página (%s, P%d) no existente. Creando nueva entrada en tabla de páginas.", file_tag, numero_pagina);

        int numero_marco_asignado = manejar_page_fault(file_tag, numero_pagina);
        
        log_info(logger_obligatorio_worker, "Query %d: - Memoria Add - File: %s - Tag: %s - Pagina: %d - Marco: %d", query->query_id, valores[0], valores[1], numero_pagina, numero_marco_asignado);

        int pagina_reservada = g_memoria->tabla_de_marcos[numero_marco_asignado].numero_pagina;

        if (pagina_reservada == -1){
            for(int i = 0; i < g_memoria->cantidad_paginas; i++){
                if(g_memoria->tabla_de_paginas[i].presente == false){
                    pagina_reservada = i;
                    g_memoria->tabla_de_marcos[numero_marco_asignado].numero_pagina = g_memoria->tabla_de_paginas[pagina_reservada].posicion_en_tabla;
                    g_memoria->tabla_de_marcos[numero_marco_asignado].libre = false;
                    break;
                }
            }
        }
        
        g_memoria->tabla_de_paginas[pagina_reservada].presente = true;
        g_memoria->tabla_de_paginas[pagina_reservada].file_tag = strdup(file_tag);
        g_memoria->tabla_de_paginas[pagina_reservada].numero_marco = numero_marco_asignado;
        g_memoria->tabla_de_paginas[pagina_reservada].numero_pagina = numero_pagina;
        g_memoria->tabla_de_paginas[pagina_reservada].bit_uso = true;

        log_info(logger_worker, "Agregando entrada de página (%s, P%d) a la tabla  de páginas.", file_tag, numero_pagina);
        
        list_add(tabla_paginas, &(g_memoria->tabla_de_paginas[pagina_reservada]));
        
        log_info(logger_worker,"Cantidad de paginas %d de la tabla de paginasd del file:tag: %s", list_size(tabla_paginas), file_tag);

        entrada_pagina = &(g_memoria->tabla_de_paginas[pagina_reservada]);

        memcpy(g_memoria->espacio_usuario + (numero_marco_asignado * g_memoria->tam_pagina), datos_storage, g_memoria->tam_pagina);

        log_info(logger_worker, "Página (%s, P%d) cargada en Marco %d.", file_tag, numero_pagina, numero_marco_asignado);

        free(datos_storage);
    }
    
    log_info(logger_obligatorio_worker, "Query %d: - Memoria Hit - File: %s - Tag: %s - Pagina: %d - Marco: %d", query->query_id, valores[0], valores[1], numero_pagina, entrada_pagina->numero_marco);

    *numero_marco = entrada_pagina->numero_marco;
    *offset_en_pagina = offset;

    if (strcmp(g_memoria->algoritmo_reemplazo, "LRU") == 0){
         entrada_pagina->timestamp_lru = obtener_timestamp_actual();
    } else if(strcmp(g_memoria->algoritmo_reemplazo, "CLOCK-M") == 0 ) {
        entrada_pagina->bit_uso = true;
    }

    usleep(g_memoria->retardo_memoria * 1000);

    char* direccion_fisica_str = concatenar_numeros(*numero_marco, *offset_en_pagina);

    void* direccion_fisica = g_memoria->espacio_usuario + ((*numero_marco) * g_memoria->tam_pagina) + (*offset_en_pagina);
    
    log_info(logger_worker, "Traducción completa: (%s, DirLógica: %d) -> Marco %d, Offset %d -> DirFísica %s.", file_tag, direccion_logica, *numero_marco, *offset_en_pagina, direccion_fisica_str);
    
    free(direccion_fisica_str);
    string_array_destroy(valores);

    return direccion_fisica;
}

int manejar_page_fault(char* file_tag, int numero_pagina)
{
    // 1. Buscar un marco libre
    int marco_libre = buscar_marco_libre();

    if (marco_libre != -1) {
        // Encontramos uno, lo usamos
        char** valores = string_split(file_tag, ":");
        log_info(logger_obligatorio_worker, "Query %d: Se asigna el Marco: %d a la Página: %d perteneciente al - File: %s - Tag: %s", query->query_id, marco_libre, numero_pagina, valores[0], valores[1]);
        string_array_destroy(valores);
        return marco_libre;
    }

    // 2. No hay marcos libres, necesitamos reemplazar una página (elegir víctima)
    log_info(logger_worker, "Memoria llena. Ejecutando algoritmo de reemplazo %s.", g_memoria->algoritmo_reemplazo);

    //Devuelve el número de pagina de la tabla general de la página víctima
    int pagina_victima = seleccionar_victima();
    
    // 3. Obtener info de la página víctima para invalidarla
    t_pte* page_victima = &(g_memoria->tabla_de_paginas[pagina_victima]);
    
    log_info(logger_worker, "file:tag %s de la pagina %d con numero de pagina: %d", g_memoria->tabla_de_paginas[0].file_tag, g_memoria->tabla_de_paginas[0].posicion_en_tabla, g_memoria->tabla_de_paginas[0].numero_pagina);
    log_info(logger_worker, "file:tag %s de la pagina %d con numero de pagina: %d", g_memoria->tabla_de_paginas[1].file_tag, g_memoria->tabla_de_paginas[1].posicion_en_tabla, g_memoria->tabla_de_paginas[1].numero_pagina);
    log_info(logger_worker, "file:tag %s de la pagina %d con numero de pagina: %d", g_memoria->tabla_de_paginas[2].file_tag, g_memoria->tabla_de_paginas[2].posicion_en_tabla, g_memoria->tabla_de_paginas[2].numero_pagina);

    char* file_tag_victima = page_victima->file_tag;
    int marco_victima = page_victima->numero_marco;
    int numero_pagina_victima = page_victima->numero_pagina;
    
    // 4. Si la víctima fue modificada, escribirla de vuelta a Storage
    if (page_victima->bit_modificado) {
        log_info(logger_worker, "Página víctima (%s, P%d) está modificada. Escribiendo a Storage.", file_tag_victima, numero_pagina_victima);
        char* datos_victima = (char*) (g_memoria->espacio_usuario + (marco_victima * g_memoria->tam_pagina));
        
        enviarPaqueteStorage(WRITE, file_tag_victima, &numero_pagina_victima, datos_victima);
        int noDeberiaDarErrorCode = recibir_int(fd_conexion_con_server_storage, logger_worker);
        noDeberiaDarErrorCode = 0; // No hacemos nada con el código de error aquí.
    }

    page_victima->presente = false;

    log_info(logger_obligatorio_worker, "## Query %d: Se reemplaza la página %s / %d por la %s / %d",
        query->query_id, file_tag_victima, numero_pagina_victima, file_tag, numero_pagina);
    
    // 5. Invalidar la entrada de la tabla de páginas de la víctima
    t_list* tabla_paginas_victima = (t_list*) dictionary_get(tablas_de_paginas, file_tag_victima);
    
    if(!list_remove_element(tabla_paginas_victima, page_victima)) log_info(logger_worker, "NO FUE REMVIDO LA PAGINA VICTIMA");
    
    return marco_victima;
}
 
int buscar_marco_libre()
{
    for (int i = 0; i < g_memoria->cantidad_marcos; i++)
    {
        if (g_memoria->tabla_de_marcos[i].libre)
        {
            return i;
        }
    }
    return -1; // No hay marcos libres
}

int seleccionar_victima() {
    if (strcmp(g_memoria->algoritmo_reemplazo, "LRU") == 0 ) {
        // Lógica LRU: Buscar el timestamp más antiguo en las páginas presentes
        uint64_t min_ts = -1;
        int victima_idx = -1;
        for (int i = 0; i < g_memoria->cantidad_paginas; i++) {
            if (g_memoria->tabla_de_paginas[i].presente && g_memoria->tabla_de_paginas[i].timestamp_lru < min_ts) {
                min_ts = g_memoria->tabla_de_paginas[i].timestamp_lru;
                victima_idx = g_memoria->tabla_de_paginas[i].posicion_en_tabla;
            }
        }
        return victima_idx;
    } 
    else { // Lógica CLOCK-M
        while (true) {
            // Primera vuelta: buscar (U=0, M=0)
            for (int i = 0; i < g_memoria->cantidad_paginas; i++) {
                t_pte* pte = &g_memoria->tabla_de_paginas[g_memoria->puntero_clock];
                g_memoria->puntero_clock = (g_memoria->puntero_clock + 1) % g_memoria->cantidad_paginas;
                
                if (pte->presente) {
                    if (!pte->bit_uso && !pte->bit_modificado) {
                        return pte->posicion_en_tabla; // Víctima encontrada: (0, 0)
                    }
                }
            }

            // Segunda vuelta: buscar (U=0, M=1), poniendo U=0
            for (int i = 0; i < g_memoria->cantidad_paginas; i++) {
                t_pte* pte = &g_memoria->tabla_de_paginas[g_memoria->puntero_clock];
                g_memoria->puntero_clock = (g_memoria->puntero_clock + 1) % g_memoria->cantidad_paginas;
                
                if (pte->presente) {
                    if (!pte->bit_uso && pte->bit_modificado) {
                        return pte->posicion_en_tabla; // Víctima encontrada: (0, 1)
                    }
                    pte->bit_uso = false; // Poner bit de uso en 0
                }
            }
            // Si no se encontró víctima en las dos pasadas, el while(true) reinicia el proceso.
            // Esto es necesario porque en la segunda vuelta cambiamos los bits de uso.
        }
    }
}

/* FUNCIONES INSTRUCCIONES */
char* concatenar_numeros(int numero1, int numero2) {
    char* str1 = string_itoa(numero1);
    char* str2 = string_itoa(numero2);
    char* resultado = string_new();
    string_append(&resultado, str1);
    string_append(&resultado, str2);
    free(str1);
    free(str2);
    return resultado;
}

void guardar_flush(char* filetag){
    if (dictionary_has_key(flushes, filetag)) {
        // Si ya existe, obtenemos el puntero al contador, lo incrementamos y lo guardamos.
        int* contador_ptr = (int*)dictionary_get(flushes, filetag);
        (*contador_ptr)++;
        log_info(logger_worker, "Commit para '%s' incrementado a %d.", filetag, *contador_ptr);
    } else {
        // Si no existe, creamos un nuevo contador en memoria y lo guardamos.
        int* nuevo_contador = malloc(sizeof(int));
        *nuevo_contador = 1;
        char* filetag_key = string_duplicate(filetag);
        dictionary_put(flushes, filetag_key, nuevo_contador);
        log_info(logger_worker, "Primer commit para '%s'. Contador inicializado en 1.", filetag);
    }
}


/* SND */
void enviarPaqueteStorage(int instruccion, void* valores1, void* valores2, void* valores3)
{
    t_buffer* buffer = malloc(sizeof(t_buffer));
    int desplazamiento = 0;
    
    // Obtenemos el QID actual (si es TAM_BLOQUE o handshake, enviamos -1)
    int qid = (query != NULL) ? query->query_id : -1;

    // Calculamos el tamaño base: siempre enviamos el QID (int) al principio
    int size_base = sizeof(int);

    switch (instruccion)
    {
    case CREATE:
    case COMMIT:
    case FLUSH:
    case DELETE: {
        char** valores = string_split(valores1, ":");
        char* file = valores[0];
        char* tag = valores[1];
        int file_length = string_length(file);
        int tag_length = string_length(tag);

        buffer->size = size_base + 2 * sizeof(uint32_t) + file_length + tag_length;
        buffer->stream = malloc(buffer->size);

        // 1. QID
        memcpy(buffer->stream + desplazamiento, &qid, sizeof(int));
        desplazamiento += sizeof(int);

        // 2. Datos originales
        memcpy(buffer->stream + desplazamiento, &file_length, sizeof(int));
        desplazamiento += sizeof(int);
        memcpy(buffer->stream + desplazamiento, file, file_length);
        desplazamiento += file_length;
        memcpy(buffer->stream + desplazamiento, &tag_length, sizeof(int));
        desplazamiento += sizeof(int);
        memcpy(buffer->stream + desplazamiento, tag, tag_length);
        desplazamiento += tag_length;

        string_array_destroy(valores);
        break;
    }
    case TAG: {
        char* file_tag_origen = (char*) valores1;
        char* file_tag_destino = (char*) valores2;

        char** parse_orig = string_split(file_tag_origen, ":");
        char** parse_dest = string_split(file_tag_destino, ":");

        int l_f_o = string_length(parse_orig[0]);
        int l_t_o = string_length(parse_orig[1]);
        int l_f_d = string_length(parse_dest[0]);
        int l_t_d = string_length(parse_dest[1]);

        buffer->size = size_base + 4 * sizeof(uint32_t) + l_f_o + l_t_o + l_f_d + l_t_d;
        buffer->stream = malloc(buffer->size);

        // 1. QID
        memcpy(buffer->stream + desplazamiento, &qid, sizeof(int));
        desplazamiento += sizeof(int);

        // 2. Datos
        memcpy(buffer->stream + desplazamiento, &l_f_o, sizeof(int)); desplazamiento += sizeof(int);
        memcpy(buffer->stream + desplazamiento, parse_orig[0], l_f_o); desplazamiento += l_f_o;
        
        memcpy(buffer->stream + desplazamiento, &l_t_o, sizeof(int)); desplazamiento += sizeof(int);
        memcpy(buffer->stream + desplazamiento, parse_orig[1], l_t_o); desplazamiento += l_t_o;

        memcpy(buffer->stream + desplazamiento, &l_f_d, sizeof(int)); desplazamiento += sizeof(int);
        memcpy(buffer->stream + desplazamiento, parse_dest[0], l_f_d); desplazamiento += l_f_d;

        memcpy(buffer->stream + desplazamiento, &l_t_d, sizeof(int)); desplazamiento += sizeof(int);
        memcpy(buffer->stream + desplazamiento, parse_dest[1], l_t_d); desplazamiento += l_t_d;

        string_array_destroy(parse_orig);
        string_array_destroy(parse_dest);
        break;
    }
    case TRUNCATE: {
        char** partes = string_split(valores1, ":");
        char* file = partes[0];
        char* tag  = partes[1];
        char* tamanio = (char*) valores2;  
        int new_size = atoi(tamanio);   
        int l_f = string_length(file); 
        int l_t = string_length(tag);

        buffer->size = size_base + 3 * sizeof(int) + l_f + l_t;
        buffer->stream = malloc(buffer->size);

        memcpy(buffer->stream + desplazamiento, &qid, sizeof(int)); desplazamiento += sizeof(int);

        memcpy(buffer->stream + desplazamiento, &l_f, sizeof(int)); desplazamiento += sizeof(int);
        memcpy(buffer->stream + desplazamiento, file, l_f); desplazamiento += l_f;

        memcpy(buffer->stream + desplazamiento, &l_t, sizeof(int)); desplazamiento += sizeof(int);
        memcpy(buffer->stream + desplazamiento, tag, l_t); desplazamiento += l_t;

        memcpy(buffer->stream + desplazamiento, &new_size, sizeof(int));
        
        string_array_destroy(partes);
        break;
    }
    case WRITE: {
        char* filetag = (char*) valores1;
        int nro_pag = *((int*)valores2);
        char* contenido = (char*)valores3;
        int tam_contenido = g_memoria->tam_pagina;

        char** partes = string_split(filetag, ":");
        int l_f = string_length(partes[0]);
        int l_t = string_length(partes[1]);

        buffer->size = size_base + 4 * sizeof(int) + l_f + l_t + tam_contenido;
        buffer->stream = malloc(buffer->size);

        memcpy(buffer->stream + desplazamiento, &qid, sizeof(int)); desplazamiento += sizeof(int);

        memcpy(buffer->stream + desplazamiento, &l_f, sizeof(int)); desplazamiento += sizeof(int);
        memcpy(buffer->stream + desplazamiento, partes[0], l_f); desplazamiento += l_f;

        memcpy(buffer->stream + desplazamiento, &l_t, sizeof(int)); desplazamiento += sizeof(int);
        memcpy(buffer->stream + desplazamiento, partes[1], l_t); desplazamiento += l_t;

        memcpy(buffer->stream + desplazamiento, &nro_pag, sizeof(int)); desplazamiento += sizeof(int);
        memcpy(buffer->stream + desplazamiento, &tam_contenido, sizeof(int)); desplazamiento += sizeof(int);
        memcpy(buffer->stream + desplazamiento, contenido, tam_contenido);

        string_array_destroy(partes);
        break;
    }
    case READ: {
        char** partes = string_split(valores1, ":");
        int l_f = string_length(partes[0]);
        int l_t = string_length(partes[1]);
        int nro_pag = *((int*)valores2);

        buffer->size = size_base + 3 * sizeof(int) + l_f + l_t;
        buffer->stream = malloc(buffer->size);

        memcpy(buffer->stream + desplazamiento, &qid, sizeof(int)); desplazamiento += sizeof(int);

        memcpy(buffer->stream + desplazamiento, &l_f, sizeof(int)); desplazamiento += sizeof(int);
        memcpy(buffer->stream + desplazamiento, partes[0], l_f); desplazamiento += l_f;

        memcpy(buffer->stream + desplazamiento, &l_t, sizeof(int)); desplazamiento += sizeof(int);
        memcpy(buffer->stream + desplazamiento, partes[1], l_t); desplazamiento += l_t;

        memcpy(buffer->stream + desplazamiento, &nro_pag, sizeof(int));

        string_array_destroy(partes);
        break;
    }
    case TAM_BLOQUE:
        buffer->size = 4; // Solo relleno, no importa QID aquí
        buffer->stream = malloc(buffer->size);
        memset(buffer->stream, 0, 4);
        break;    
    }

    t_paquete* paquete = malloc(sizeof(t_paquete));
    paquete->codigo_operacion = instruccion;
    paquete->buffer = buffer;
    
    void* streamAEnviar = malloc(paquete->buffer->size + sizeof(int) + sizeof(int));
    desplazamiento = 0;
    memcpy(streamAEnviar + desplazamiento, &(paquete->codigo_operacion), sizeof(int));
    desplazamiento += sizeof(int);
    memcpy(streamAEnviar + desplazamiento, &(paquete->buffer->size), sizeof(int));
    desplazamiento += sizeof(uint32_t);
    memcpy(streamAEnviar + desplazamiento, paquete->buffer->stream, paquete->buffer->size);
    
    send(fd_conexion_con_server_storage, streamAEnviar, (sizeof(int) + paquete->buffer->size + sizeof(int)), 0);

    free(streamAEnviar);
    free(paquete->buffer->stream);
    free(paquete->buffer);
    free(paquete);
}

void enviarPaqueteMaster(int instruccion, void* valores1, void* valores2, void* valores3)
{
    t_buffer* buffer = malloc(sizeof(t_buffer));
    int desplazamiento = 0;
    
    switch (instruccion)
    {
        case DESALOJO:
        case END_QUERY:
        case ERROR_QUERY:

            queries_specs* query = (queries_specs*)valores1;
            int query_id = query->query_id;
            char* path_query = strdup(query->path_query); // lo guardo como copia independiente.
            int path_query_length = string_length(path_query);
            int pc = query->pc;

            log_trace(logger_worker, "- query ID: %d", query_id);
            log_trace(logger_worker, "- path query length: %d", path_query_length);
            log_trace(logger_worker, "- path query: %s", path_query);
            log_trace(logger_worker, "- PC: %d", pc);

            buffer->size = 3 * sizeof(int) + path_query_length;
            buffer->stream = malloc(buffer->size);

            memcpy(buffer->stream + desplazamiento, &query_id, sizeof(int));
            desplazamiento += sizeof(int);
            memcpy(buffer->stream + desplazamiento, &path_query_length, sizeof(int));
            desplazamiento += sizeof(int);
            memcpy(buffer->stream + desplazamiento, path_query, path_query_length);
            desplazamiento += path_query_length;
            memcpy(buffer->stream + desplazamiento, &pc, sizeof(int));
            desplazamiento += sizeof(int);
            break;

        case LECTURA:

            char* filetag = (char*) valores1;
            char* contenido = (char*) valores2;
            int filetag_length = string_length(filetag);
            int contenido_length = string_length(contenido);
            
            log_trace(logger_worker, "- file:tag length: %d", filetag_length);
            log_trace(logger_worker, "- file:tag: %s", filetag);
            log_trace(logger_worker, "- contenido length: %d", contenido_length);
            log_trace(logger_worker, "- contenido: %s", contenido);

            buffer->size = 2 * sizeof(int) + filetag_length + contenido_length;
            buffer->stream = malloc(buffer->size);

            memcpy(buffer->stream + desplazamiento, &filetag_length, sizeof(int));
            desplazamiento += sizeof(int);
            memcpy(buffer->stream + desplazamiento, filetag, filetag_length);
            desplazamiento += filetag_length;
            memcpy(buffer->stream + desplazamiento, &contenido_length, sizeof(int));
            desplazamiento += sizeof(int);
            memcpy(buffer->stream + desplazamiento, contenido, contenido_length);
            break;

        default:
            log_error(logger_worker, "Codigo de instrucción inválido.");
            break;
    }

    // Creo Paquete para enviar
    t_paquete* paquete = malloc(sizeof(t_paquete));

    paquete->codigo_operacion = instruccion;
    paquete->buffer = buffer;
    
    //Crear el stream final para enviar el socket
    void* streamAEnviar = malloc(paquete->buffer->size + sizeof(int) + sizeof(int));
    desplazamiento = 0;
    memcpy (streamAEnviar + desplazamiento, &(paquete->codigo_operacion), sizeof(int)); // el op code
    desplazamiento += sizeof(int);
    memcpy (streamAEnviar + desplazamiento, &(paquete->buffer->size), sizeof(int)); //size
    desplazamiento += sizeof(uint32_t);
    memcpy (streamAEnviar + desplazamiento, paquete->buffer->stream, paquete->buffer->size); //buffer

    send(fd_conexion_con_server_master, streamAEnviar, (sizeof(int) + paquete->buffer->size + sizeof(int)), 0);

    free(streamAEnviar);
    free(paquete->buffer->stream);
    free(paquete->buffer);
    free(paquete);
}


/*RCVS*/
void* recibirPaqueteMaster(int unSocket)
{   
    t_paquete* valoresSerializados = malloc(sizeof(t_paquete));
    valoresSerializados->buffer = malloc(sizeof(t_buffer));
        
    // Recibimos el codigo de operacion
    int bytesRecibidos = recv(unSocket, &(valoresSerializados->codigo_operacion), sizeof(int), MSG_WAITALL);
    if (bytesRecibidos <= 0)
    {
        // El otro lado cerró la conexión o hubo un error
        log_info(logger_worker,"La conexión fue cerrada por Master o hubo un error.");
        free(valoresSerializados->buffer);
        free(valoresSerializados);
        return NULL;
    }

    // Recibir el tamaño del buffer
    if (recv(unSocket, &(valoresSerializados->buffer->size), sizeof(uint32_t), MSG_WAITALL) <= 0) {
        log_error(logger_worker, "Error al recibir tamaño del buffer size");
        free(valoresSerializados->buffer);
        free(valoresSerializados);
        return NULL;
    }

    valoresSerializados->buffer->stream = malloc(valoresSerializados->buffer->size);

    if (recv(unSocket, valoresSerializados->buffer->stream, valoresSerializados->buffer->size, MSG_WAITALL) <= 0) {
        log_error(logger_worker, "Error al recibir el contenido del buffer stream");
        free(valoresSerializados->buffer);
        free(valoresSerializados);
        return NULL;
    }
    
    void* streamAux = valoresSerializados->buffer->stream;
    void* valores = NULL;
    // manipulacion_de_query(query); // LO COMENTO XQ SI NO ROMPE (QUERY NO ESTÁ INICIALIZADO).
    switch (valoresSerializados->codigo_operacion)
    {
    case QUERY:
        queries_specs* proceso = malloc(sizeof(queries_specs));
        
        int path_query_length = 0;
        memcpy(&path_query_length, streamAux, sizeof(int));
        streamAux += sizeof(int);
        
        proceso->path_query = malloc(path_query_length + 1);
        memcpy(proceso->path_query, streamAux, path_query_length);
        proceso->path_query[path_query_length] = '\0';
        streamAux += path_query_length;
        
        memcpy(&proceso->query_id, streamAux, sizeof(int)); 
        streamAux += sizeof(int);

        memcpy(&proceso->pc, streamAux, sizeof(int)); 
        streamAux += sizeof(int); 
        
        valores = malloc(sizeof(queries_specs));
        memcpy(valores, proceso, sizeof(queries_specs));
        free(proceso);
        break;
    default:
        perror("OPCODE INVALIDO");
        break;
    }

    free(valoresSerializados->buffer->stream);
    free(valoresSerializados->buffer);
    free(valoresSerializados);

    return valores;
}

void* recibirPaqueteStorage(int unSocket)
{   
    t_paquete* valoresSerializados = NULL;
    if (!recibir_paquete_storage_simple(unSocket, &valoresSerializados)) {
        log_info(logger_worker,"La conexión fue cerrada por Storage o hubo un error.");
        return NULL;
    }
    void* valores = NULL;
    //void* streamAux = valoresSerializados->buffer->stream;

    switch (valoresSerializados->codigo_operacion)
    {
    case READ: {
        int status = 0; void* data = NULL; int size = 0;
        if (!parse_read_packet(valoresSerializados, &status, &data, &size)) {
            valores = NULL;
            break;
        }
        valores = data; // devolver data del bloque
        break;
    }
    default:
        log_warning(logger_worker, "Código de operación desconocido recibido: %d",
                    valoresSerializados->codigo_operacion);
        break;
    }

    if (valoresSerializados) {
        if (valoresSerializados->buffer && valoresSerializados->buffer->stream)
            free(valoresSerializados->buffer->stream);
        if (valoresSerializados->buffer) free(valoresSerializados->buffer);
        free(valoresSerializados);
    }

    return valores;  // devuelve la data del READ (o NULL)
}

int recibir_ErrorCode(cod_operacion_storage instruccion, void* parametro1, void* parametro2)
{
    enviarPaqueteStorage(instruccion, parametro1, parametro2, NULL);
    
    errorCode = recibir_int(fd_conexion_con_server_storage, logger_worker);
    
    if (errorCode < 1) 
    {
        hayError = true;
        log_error(logger_worker, "Error en Storage. Código de error: %s", tipoDeError(errorCode));
    }else{
        hayError = false;
    }

    return errorCode;
}


/* HANDSHAKE*/
bool realizar_handshake_master()
{
    int resultado_handshake = enviar_cod_HS(MASTER, WORKER, fd_conexion_con_server_master, logger_worker);
    if(resultado_handshake == -1)
        return false;
    
    int worker_id = atoi(identificador);

    // Enviar ID del worker usando paquete
    t_paquete* paquete = crear_paquete();
    agregar_a_paquete(paquete, &worker_id, sizeof(int));
    enviar_paquete(paquete, fd_conexion_con_server_master, logger_worker);
    eliminar_paquete(paquete);
    
    log_info(logger_worker, "Handshake con Master completado - Worker ID: %d", worker_id);
    return true;
}

bool realizar_handshake_storage()
{
    int respuestaEsperada = 4, handshake = 3; // Envía 3 (WORKER) y espera 4 (STORAGE)
    send(fd_conexion_con_server_storage, &handshake, sizeof(int), 0);
    int respuesta = 0;
    recv(fd_conexion_con_server_storage, &respuesta, sizeof(int),MSG_WAITALL);
    if (respuesta != respuestaEsperada) {
        perror("Error en el Handshake \n");
        return false;
    }
    log_info(logger_worker, "Handshake con Storage completado");
    return true;
}


/* DESALOJO QUERY */
void chequeoDesalojo(char* filetag)
{   
    int codigo_operacion;
    int bytes = recv(fd_conexion_con_server_master, &codigo_operacion, sizeof(int), MSG_DONTWAIT);
    if (bytes == 0) {
        log_error(logger_obligatorio_worker, "Conexión cerrada por el Master.");
        ciclo = 0;
        return;
    }

    if (bytes < 0) {
        return; // no hay nada para leer ahora
    }

    log_warning(logger_worker, "Ejecutando DESALOJO.");

    log_debug(logger_worker, "[DESALOJO] Llegó OPCODE=%d desde Master. Recibiendo payload...", codigo_operacion);

    uint32_t sizeBuffer = 0;
    recv(fd_conexion_con_server_master, &sizeBuffer, sizeof(uint32_t), MSG_WAITALL);

    void* stream = malloc(sizeBuffer);
    recv(fd_conexion_con_server_master, stream, sizeBuffer, MSG_WAITALL);

    int qid_recibido;
    memcpy(&qid_recibido, stream, sizeof(int));

    free(stream);

    if (codigo_operacion == DESALOJO && qid_recibido == query->query_id && ciclo != 0)
    {
        log_info(logger_obligatorio_worker, "## Query %d: Desalojada por pedido del Master", qid_recibido);
        
        int pc_actual = query->pc;

        log_debug(logger_worker, "[DESALOJO] Respondiendo a Master con PC_QUERY (QID=%d, PC=%d)", query->query_id, query->pc);

        t_paquete* paquete = crear_paquete();
        paquete->codigo_operacion = PC_QUERY;

        paquete->buffer = malloc(sizeof(t_buffer));
        paquete->buffer->size = sizeof(int) * 2;
        paquete->buffer->stream = malloc(paquete->buffer->size);

        int offset = 0;
        memcpy(paquete->buffer->stream + offset, &qid_recibido, sizeof(int));
        offset += sizeof(int);
        memcpy(paquete->buffer->stream + offset, &pc_actual, sizeof(int));

        enviar_paquete(paquete, fd_conexion_con_server_master, logger_obligatorio_worker);
        eliminar_paquete(paquete);

        // CORRECCIÓN AQUÍ: Verificar que la tabla exista antes de usarla
        if (filetag != NULL) {
            t_list* tabla_paginas = (t_list*)dictionary_get(tablas_de_paginas, filetag);

            if (tabla_paginas != NULL) { // <--- ESTO EVITA EL SEGFAULT
                int cantidad_paginas = list_size(tabla_paginas);

                log_info(logger_worker, "FLUSH: Enviando páginas modificadas de '%s' a Storage.", filetag);

                for (int i = 0; i < cantidad_paginas; i++) {
                    t_pte* entrada_pagina = (t_pte*)list_get(tabla_paginas, i);

                    if (entrada_pagina->presente && entrada_pagina->bit_modificado) {
                        void* destino_pagina = malloc(g_memoria->tam_pagina);
                        int numero_marco = entrada_pagina->numero_marco;
                        void* origen_pagina = g_memoria->espacio_usuario + (numero_marco * g_memoria->tam_pagina);

                        memcpy(destino_pagina, origen_pagina, g_memoria->tam_pagina);

                        enviarPaqueteStorage(WRITE, filetag, &(entrada_pagina->numero_pagina), destino_pagina);

                        errorCode = recibir_int(fd_conexion_con_server_storage, logger_worker);        
                        if (errorCode < 1){
                            hayError = true;
                            log_error(logger_worker, "Error en Storage durante desalojo. Código: %s", tipoDeError(errorCode));
                        } else {
                            hayError = false;
                        }
                        free(destino_pagina);
                    }
                }
            }
        }
        ciclo = 0;    // Interrumpir ejecucion de la Query
    }
    return;
}

/* =========================
   Helpers para protocolo READ con Storage
   ========================= */

// Recibe un paquete básico desde Storage: opcode + size + stream. Devuelve true si OK.
bool recibir_paquete_storage_simple(int sock, t_paquete** out_paquete) {
    t_paquete* p = malloc(sizeof(t_paquete));
    p->buffer = malloc(sizeof(t_buffer));

    int br = recv(sock, &(p->codigo_operacion), sizeof(int), MSG_WAITALL);
    if (br <= 0) { free(p->buffer); free(p); return false; }

    if (recv(sock, &(p->buffer->size), sizeof(uint32_t), MSG_WAITALL) <= 0) {
        free(p->buffer); free(p); return false;
    }

    p->buffer->stream = NULL;
    if (p->buffer->size > 0) {
        p->buffer->stream = malloc(p->buffer->size);
        if (!p->buffer->stream) { free(p->buffer); free(p); return false; }
        if (recv(sock, p->buffer->stream, p->buffer->size, MSG_WAITALL) <= 0) {
            free(p->buffer->stream); free(p->buffer); free(p); return false;
        }
    }

    log_info(logger_worker, "Dstos recibidos de storage: %s", (char*) p->buffer->stream);

    *out_paquete = p;
    return true;
}

// Parsea el contenido del paquete READ: [status:int][data_size:int][data]
// Devuelve true si status==1 y setea *data con un malloc de data_size.
bool parse_read_packet(const t_paquete* paquete, int* out_status, void** data, int* data_size) {
    if (!paquete || !paquete->buffer) return false;
    if (paquete->buffer->size < (uint32_t)sizeof(int)) return false;

    void* stream = paquete->buffer->stream;
    int status = 0; memcpy(&status, stream, sizeof(int));
    if (out_status) *out_status = status;

    if (status != 1) {
        // No hay data en caso de error
        if (data) *data = NULL;
        if (data_size) *data_size = 0;
        return false;
    }

    if (paquete->buffer->size < (uint32_t)(sizeof(int) + sizeof(int))) return false;
    int size = 0; memcpy(&size, stream + sizeof(int), sizeof(int));
    if (size <= 0 || (uint32_t)(sizeof(int) + sizeof(int) + size) > paquete->buffer->size) return false;

    void* buf = malloc(size);
    memcpy(buf, stream + sizeof(int) + sizeof(int), size);

    if (data) *data = buf;
    if (data_size) *data_size = size;
    return true;
}

// Envia READ y recibe la página en un solo paso. Devuelve true si obtuvo data.
bool solicitar_read_pagina(const char* file_tag, int numero_pagina, void** out_data, int* out_size) {
    enviarPaqueteStorage(READ, (void*)file_tag, &numero_pagina, NULL);

    t_paquete* resp = NULL;
    if (!recibir_paquete_storage_simple(fd_conexion_con_server_storage, &resp)) {
        log_error(logger_worker, "Error recibiendo paquete desde Storage");
        return false;
    }
    if (resp->codigo_operacion != READ) {
        log_warning(logger_worker, "Se esperaba opcode READ, recibido: %d", resp->codigo_operacion);
        if (resp->buffer->stream){free(resp->buffer->stream); free(resp->buffer); free(resp);}
        return false;
    }

    int status = 0; void* data = NULL; int size = 0;
    bool ok = parse_read_packet(resp, &status, &data, &size);

    if (resp->buffer->stream) free(resp->buffer->stream);
    free(resp->buffer); free(resp);

    if (!ok) {
        if (status < 0) {
            errorCode = status;
            hayError = true;
            log_error(logger_worker, "Error en READ (solicitar_read_pagina). Código: %s", tipoDeError(errorCode));
        }
        return false;
    }

    // Guardas
    if (out_data) *out_data = data; else free(data);
    if (out_size) *out_size = size;
    return true;
}


/* EXTRAS */

long int obtener_timestamp_actual() {
    struct timeval tv;
    gettimeofday(&tv, NULL);
    return (long int)(tv.tv_sec * 1000 + tv.tv_usec / 1000); // Convertir a milisegundos
}

instruction_code getInstructionCode(char* instr)
{
    if (strcmp(instr, "CREATE") == 0) return CREATEE;
    else if (strcmp(instr, "TRUNCATE") == 0) return TRUNCATEE;
    else if (strcmp(instr, "WRITE") == 0) return WRITEE;
    else if (strcmp(instr, "FLUSH") == 0) return FLUSHH;
    else if (strcmp(instr, "COMMIT") == 0) return COMMITT;
    else if (strcmp(instr, "READ") == 0) return READD;
    else if (strcmp(instr, "TAG") == 0) return TAGG;
    else if (strcmp(instr, "DELETE") == 0) return DELETEE;
    else if (strcmp(instr, "END\0") == 0) return ENDD;
    return -1;  // Caso por defecto para una instrucción no válida
}

char* tipoDeError(int codigo)
{
    if (codigo == ST_ERR_FILE_TAG_INEXISTENTE) return "FILE:TAG INEXISTENTE";
    else if(codigo == ST_ERR_FILE_TAG_PREXISTENTE) return "FILE:TAG PREXISTENTE";
    else if(codigo == ST_ERR_SIN_ESPACIO) return "SIN ESPACIO";
    else if(codigo == ST_ERR_ESPACIO_INSUFICIENTE) return "ESPACIO INSUFICIENTE";
    else if(codigo == ST_ERR_ESCRITURA_NO_PERMITIDA) return "ESCRITURA NO PERMITIDA";
    else if(codigo == ST_ERR_FUERA_LIMITE) return "FUERA DE LIMITE";
    else if(codigo == STR_ERR_FALTA_ARGUMENTOS) return "FALTA ARGUMENTOS";
    else return "ERROR DESCONOCIDO";

}

void liberar_recursos_worker(void) {
    config_destroy(worker_config);
    log_destroy(logger_worker);
    log_destroy(logger_obligatorio_worker);
}
