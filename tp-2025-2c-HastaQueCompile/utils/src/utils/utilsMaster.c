#include "utilsMaster.h"
#include "utilsQueryControl.h"
#include "utilsWorker.h"
#include <semaphore.h>

// Config y logger
t_config* config_master = NULL;
t_log* logger_master = NULL;

// Parámetros
char* puerto_escucha = NULL;
char* algoritmo_planificacion = NULL;
int tiempo_aging = -1;
char* master_log_level = NULL;

// Globales
int fd_escucha = -1;
int contador_QID = 0;

// Colas
t_list* cola_ready = NULL;
t_list* cola_exec = NULL;
t_list* cola_exit = NULL;
t_list* workers = NULL;

// Mutexes
pthread_mutex_t mutex_cola_ready;
pthread_mutex_t mutex_cola_exec;
pthread_mutex_t mutex_cola_exit;
pthread_mutex_t mutex_workers;
pthread_mutex_t mutex_QID;
pthread_mutex_t mutex_finalizacion;

// Semáforos
sem_t hay_query_en_READY;
sem_t hay_worker_libre;
sem_t fin_desalojo;

// Hilo principal
pthread_t planificador;

// ==============================================================================================================================
// --------------------------------------------------- INICIALIZAR --------------------------------------------------------------
// ==============================================================================================================================

void extraer_parametros_master()
{
	puerto_escucha = config_get_string_value(config_master, "PUERTO_ESCUCHA");
    algoritmo_planificacion = config_get_string_value(config_master, "ALGORITMO_PLANIFICACION");
    tiempo_aging = config_get_int_value(config_master, "TIEMPO_AGING");
    master_log_level = config_get_string_value(config_master, "LOG_LEVEL");
}

void mostrar_parametros_master()
{
    log_info(logger_master, "Iniciando módulo Master.");
    log_info(logger_master, "- puerto de escucha: %s", puerto_escucha);
    log_info(logger_master, "- algoritmo de planificación: %s", algoritmo_planificacion);
    log_info(logger_master, "- tiempo de aging: %d", tiempo_aging);
    log_info(logger_master, "- log level: %s", master_log_level);
}

void inicializar_planificador(){
    inicializar_colas_planificador();
    inicializar_mutexes_planificador();
    inicializar_semaforos_planificador();
}

void inicializar_colas_planificador(){
    workers = list_create();
    cola_ready = list_create();
    cola_exec = list_create();
    cola_exit = list_create();
}

void inicializar_mutexes_planificador(){
    pthread_mutex_init(&mutex_QID, NULL);
    pthread_mutex_init(&mutex_workers, NULL);
    pthread_mutex_init(&mutex_cola_ready, NULL);
    pthread_mutex_init(&mutex_cola_exec, NULL);
    pthread_mutex_init(&mutex_cola_exit, NULL);
    pthread_mutex_init(&mutex_finalizacion, NULL);
}

void inicializar_semaforos_planificador(){
    sem_init(&hay_query_en_READY, 0, 0);
    sem_init(&hay_worker_libre, 0, 0);
    sem_init(&fin_desalojo, 0, 0);
}

// ==============================================================================================================================
// ---------------------------------------------------- FINALIZAR ---------------------------------------------------------------
// ==============================================================================================================================

void finalizar_planificador(){
    pthread_join(planificador, NULL);
    liberar_colas_planificador();
    liberar_mutexes_planificador();
    liberar_semaforos_planificador();
}

void liberar_colas_planificador(){
    list_destroy_and_destroy_elements(cola_ready, free); // NOTA: acá habría que usar las funciones destruir_query() y destruir_worker().
    list_destroy_and_destroy_elements(cola_exec, free);
    list_destroy_and_destroy_elements(cola_exit, free);
    list_destroy_and_destroy_elements(workers, free);
}

void liberar_mutexes_planificador(){
    pthread_mutex_destroy(&mutex_QID);
    pthread_mutex_destroy(&mutex_workers);
    pthread_mutex_destroy(&mutex_cola_ready);
    pthread_mutex_destroy(&mutex_cola_exec);
    pthread_mutex_destroy(&mutex_cola_exit);
    pthread_mutex_destroy(&mutex_finalizacion);

}

void liberar_semaforos_planificador(){
    sem_destroy(&hay_query_en_READY);
    sem_destroy(&hay_worker_libre);
    sem_destroy(&fin_desalojo);
}

// ==============================================================================================================================
// ----------------------------------------------- ATENDER SOLICITUDES ----------------------------------------------------------
// ==============================================================================================================================

// Precondición: los parámetros y variables globales del Master fueron inicializados.
int lanzar_manejador_solicitudes()
{
	pthread_t manejador_solicitudes;
	int res_pthread_create = pthread_create(&manejador_solicitudes, NULL, atender_solicitudes, NULL);
	if(res_pthread_create != 0)
	{
		log_error(logger_master, "Error de pthread_create() (%s).", strerror(res_pthread_create));
		return -1;
	}
	int res_pthread_detach = pthread_detach(manejador_solicitudes);
	if(res_pthread_detach != 0)
	{
		log_error(logger_master, "Error de pthread_detach() (%s).", strerror(res_pthread_detach));
		return -1;
	}
	return 0;
}

// Precondición: el hilo manejador de solicitudes fue creado y detacheado.
void* atender_solicitudes(void* arg)
{
	while(fd_escucha != -1)
	{
		int fd_conexion = esperar_cliente_BIS(fd_escucha, logger_master);
		if(fd_conexion == -1)
		    continue; // vuelvo a escuchar conexiones.
		log_warning(logger_master, "Se registró una nueva conexión (socket %d).", fd_conexion);

        t_codigo_HS cod_cliente = recibir_cod_cliente(fd_conexion);
        switch(cod_cliente)
        {
            case QUERY_CONTROL:
                log_debug(logger_master, "Handshake exitoso. Conectado a un módulo %s.", codigo_HS_a_string(cod_cliente));
                if(lanzar_atendedor_QC(fd_conexion))
                {
                    log_error(logger_master, "No se pudo lanzar el hilo para atender la QC. Finalizando la conexión.");
                    cerrar_socket(fd_conexion, logger_master);
                }
                break;

            case WORKER:
                log_debug(logger_master, "Handshake exitoso. Conectado a un módulo %s.", codigo_HS_a_string(cod_cliente));
                if(lanzar_atendedor_worker(fd_conexion))
                {
                    log_error(logger_master, "No se pudo lanzar el hilo para atender el Worker. Finalizando la conexión.");
                    cerrar_socket(fd_conexion, logger_master);
                }
                break;

            case HS_ERROR:
            default:
                log_error(logger_master, "Error en el handshake. Finalizando la conexión.");
                cerrar_socket(fd_conexion, logger_master);
        }
	}
	return NULL;
}

// Precondición: el socket de conexión fue creado y está andando (estamos conectados a un cliente).
t_codigo_HS recibir_cod_cliente(int fd_conexion)
{
    t_codigo_HS cod_recibido = HS_ERROR;
    int bytes_recibidos = recv(fd_conexion, &cod_recibido, sizeof(t_codigo_HS), MSG_WAITALL);
    if(bytes_recibidos == -1)
    {
        log_error(logger_master, "Error de recv() (%s).", strerror(errno));
        return HS_ERROR;
    }
    if(bytes_recibidos == 0)
    {
        log_error(logger_master, "Error de recv() (El remitente cerro la conexion).");
        return HS_ERROR;
    }
    t_codigo_HS cod_respuesta = HS_ERROR;
    if(cod_recibido != QUERY_CONTROL && cod_recibido != WORKER)
    {
        if(send(fd_conexion, &cod_respuesta, sizeof(t_codigo_HS), 0) == -1)
        {
            log_error(logger_master, "Error de send() (%s).", strerror(errno));
            return HS_ERROR;
        }
        log_error(logger_master, "Codigo de cliente invalido (se esperaba QUERY_CONTROL o WORKER pero se recibió %s).", codigo_HS_a_string(cod_recibido));
        return HS_ERROR;
    }
    else cod_respuesta = MASTER;
    if(send(fd_conexion, &cod_respuesta, sizeof(t_codigo_HS), 0) == -1)
    {
        log_error(logger_master, "Error de send() (%s).", strerror(errno));
        return HS_ERROR;
    }
    return cod_recibido;
}
// Nota: este handshake es específico del Master pues es el único que puede recibir dos clientes distintos.

// ==============================================================================================================================
// --------------------------------------------------- ATENDER QC ---------------------------------------------------------------
// ==============================================================================================================================

// Precondición: el handshake fue exitoso y se identificó al cliente (estamos conectados a un QC).
int lanzar_atendedor_QC(int fd_conexion)
{
	pthread_t atendedor_QC;
    int* fd_conexion_ptr = malloc(sizeof(int)); // liberar luego, cuando ya no se lo necesite.
    *fd_conexion_ptr = fd_conexion;

	int res_pthread_create = pthread_create(&atendedor_QC, NULL, atender_QC, (void*)fd_conexion_ptr);
	if(res_pthread_create != 0)
	{
		log_error(logger_master, "Error de pthread_create() (%s).", strerror(res_pthread_create));
		return -1;
	}
	int res_pthread_detach = pthread_detach(atendedor_QC);
	if(res_pthread_detach != 0)
	{
		log_error(logger_master, "Error de pthread_detach() (%s).", strerror(res_pthread_detach));
		return -1;
	}
	return 0;
}

// Precondición: el hilo atendedor del QC fue creado y detacheado (y seguimos conectados al QC).
void* atender_QC(void* arg)
{
    int fd_conexion = *(int*)arg;
    free(arg);
    if(enviar_confirmacion(fd_conexion, logger_master))
    {
        log_error(logger_master, "No se pudo enviar la confirmación de inicio de comunicación.");
        cerrar_socket(fd_conexion, logger_master);
        return NULL;
    }
    t_query* query = recibir_query_QC(fd_conexion);
    if(!query)
    {
        log_error(logger_master, "No se pudo crear la Query. Finalizando comunicación.");
        cerrar_socket(fd_conexion, logger_master);
        return NULL;
    }
    log_info(logger_master, 
            "## Se conecta un Query Control para ejecutar la Query '%s' con prioridad %d - Id asignado: %d. Nivel multiprocesamiento %d", 
            query->path, query->prioridad, query->QID, (nivel_MP()));

    mostrar_queries_activas();
    sem_post(&hay_query_en_READY); // le avisa al plani (a AMBOS).

    esperar_desconexion(query, fd_conexion); // se queda escuchando por si la QC se desconecta (y en cuyo caso finaliza la Query).
    cerrar_socket(fd_conexion, logger_master);
    return NULL;
}

// Precondición: el hilo atendedor del QC está andando.
int enviar_confirmacion(int fd_conexion, t_log* logger)
{
    t_codigo_HS cod_a_enviar = HS_OK;
    if(send(fd_conexion, &cod_a_enviar, sizeof(t_codigo_HS), 0) == -1)
    {
        log_error(logger, "Error de send() (%s).", strerror(errno));
        return -1;
    }
    return 0;
}

t_query* recibir_query_QC(int fd_conexion)
{
    t_paquete* paquete = recibir_paquete(fd_conexion, logger_master, 1);
    if (!paquete || paquete->codigo_operacion != NUEVA_QUERY)
    {
        log_error(logger_master, "No se recibió una Query válida del Query Control.");
        if (paquete) eliminar_paquete(paquete);
        return NULL;
    }
    int offset = 0;

    int path_len;
    memcpy(&path_len, paquete->buffer->stream + offset, sizeof(int));
    offset += sizeof(int);

    char* path = malloc(path_len);
    memcpy(path, paquete->buffer->stream + offset, path_len);
    offset += path_len;

    int prioridad;
    memcpy(&prioridad, paquete->buffer->stream + offset, sizeof(int));

    eliminar_paquete(paquete);

    t_query* query = crear_query(path, prioridad, fd_conexion);

    free(path);
    return query;
}

// Precondición: el hilo atendedor del QC está andando.
void esperar_desconexion(t_query* query, int fd_conexion)
{
    int buffer;
    int recibidos = recv(fd_conexion, &buffer, sizeof(int), 0); // bloqueante.
    if(recibidos == -1)
    {
        log_error(logger_master, "Error de recv() (%s).", strerror(errno));
        return;
    }
    if(recibidos == 0)
    {
        log_warning(logger_master, "Se desconectó un módulo QUERY CONTROL (socket %d).", fd_conexion);
        if(query->estado != EXIT)
        {
            log_info(logger_master, "## Se desconecta un Query Control. Se finaliza la Query %d con prioridad %d. Nivel multiprocesamiento %d", query->QID, query->prioridad, nivel_MP());
            finalizar_query(query, DESCONEXION_QC); // si la Query no había finalizado con END, la finalizo.
            mostrar_queries_activas();
        }
        else
            log_debug(logger_master, "La Query asociada (QID %d) ya había finalizado.", query->QID);
        return;
    }
    log_warning(logger_master, "Se recibieron %d bytes (?).", recibidos); // en este punto ya no deberían llegar bytes del QC.
    return;
}
// Dos caminos posibles:
// 1) La Query finaliza con END -> se cierra la conexión con el QC -> llega el aviso de DESCONEXIÓN -> la Query ya estaba en EXIT -> NO corresponde finalizarla.
// 2) Se desconecta el QC -> llega el aviso de DESCONEXIÓN -> la Query estaba en READY o EXEC -> corresponde finalizarla.

void enviar_paquete_QC(t_codigo_QC_master codigo, void* data, int data_size, int fd_qc)
{
    int desplazamiento = 0;

    // Buffer
    t_buffer* buffer = malloc(sizeof(t_buffer));
    buffer->size = data_size;

    if(data_size > 0) {
        buffer->stream = malloc(data_size);
        memcpy(buffer->stream, data, data_size);
    } else {
        buffer->stream = NULL;
    }

    // Paquete
    t_paquete* paquete = malloc(sizeof(t_paquete));
    paquete->codigo_operacion = codigo;
    paquete->buffer = buffer;

    // Stream final
    int total_size = sizeof(int) + sizeof(int) + buffer->size;
    void* streamAEnviar = malloc(total_size);

    memcpy(streamAEnviar + desplazamiento, &codigo, sizeof(int));
    desplazamiento += sizeof(int);

    memcpy(streamAEnviar + desplazamiento, &(buffer->size), sizeof(int));
    desplazamiento += sizeof(int);

    if(buffer->size > 0)
        memcpy(streamAEnviar + desplazamiento, buffer->stream, buffer->size);

    // Enviar
    int enviados = send(fd_qc, streamAEnviar, total_size, 0);

    if(enviados == -1) log_error(logger_master, "Error enviando paquete a QC: %s", strerror(errno));

    // Liberar
    free(streamAEnviar);
    if(buffer->stream) free(buffer->stream);
    free(buffer);
    free(paquete);
}


bool enviar_lectura_a_QC(int fd_qc, char* filetag, int filetag_length, char* contenido, int contenido_length)
{   
    char test;
    int status = recv(fd_qc, &test, 1, MSG_PEEK | MSG_DONTWAIT);

    if (status == 0){
        log_debug(logger_master, "No se puede enviar lectura a la QC (fd=%d): la conexion fue cerrada.", fd_qc);
        return false;
    }
    
    int desplazamiento = 0;

    int data_size = sizeof(int) + filetag_length + sizeof(int) + contenido_length;

    void* data = malloc(data_size);

    memcpy(data + desplazamiento, &filetag_length, sizeof(int));
    desplazamiento += sizeof(int);

    memcpy(data + desplazamiento, filetag, filetag_length);
    desplazamiento += filetag_length;

    memcpy(data + desplazamiento, &contenido_length, sizeof(int));
    desplazamiento += sizeof(int);

    memcpy(data + desplazamiento, contenido, contenido_length);

    enviar_paquete_QC(LECTURA_FILE, data, data_size, fd_qc);

    free(data);

    return true;
}

// ==============================================================================================================================
// -------------------------------------------------- ATENDER WORKER ------------------------------------------------------------
// ==============================================================================================================================

int lanzar_atendedor_worker(int fd_conexion)
{
	pthread_t atendedor_workers;
    int* fd_conexion_ptr = malloc(sizeof(int)); // liberar luego, cuando ya no se lo necesite.
    *fd_conexion_ptr = fd_conexion;

	int res_pthread_create = pthread_create(&atendedor_workers, NULL, atender_worker, (void*)fd_conexion_ptr);
	if(res_pthread_create != 0)
	{
		log_error(logger_master, "Error de pthread_create() (%s).", strerror(res_pthread_create));
		return -1;
	}
	int res_pthread_detach = pthread_detach(atendedor_workers);
	if(res_pthread_detach != 0)
	{
		log_error(logger_master, "Error de pthread_detach() (%s).", strerror(res_pthread_detach));
		return -1;
	}
	return 0;
}

void* atender_worker(void* arg)
{
    int fd_conexion = *(int*)arg;
    free(arg);
    t_paquete* paquete_worker = recibir_paquete(fd_conexion, logger_master, 1); // bloqueante.
    if(paquete_worker == NULL)
    {
        log_error(logger_master, "Error al recibir el ID del Worker. Finalizando la conexión.");
        cerrar_socket(fd_conexion, logger_master);
        return NULL;
    }
    int WID = *(int*)(paquete_worker->buffer->stream);
    eliminar_paquete(paquete_worker);

    t_worker* worker = crear_worker(WID, fd_conexion); // lo crea, lo inicializa y lo carga en cola 'workers'.
    log_info(logger_master, "## Se conecta el Worker %d - Cantidad total de Workers: %d", worker->WID, nivel_MP());

    mostrar_workers();
    //
    if(strcmp(algoritmo_planificacion, "FIFO") == 0)
        sem_post(&hay_worker_libre); // le avisa al plani FIFO
    else if(strcmp(algoritmo_planificacion, "PRIORIDADES") == 0)
        sem_post(&hay_query_en_READY);  // le avisa al plani de prioridades
    //

    esperar_mensajes_worker(worker, fd_conexion); // bloqueante.
    return NULL;
}

// Precondición: el hilo atendedor del Worker está andando.
void esperar_mensajes_worker(t_worker* worker, int fd_conexion)
{
    log_debug(logger_master, "Escuchando mensajes del Worker %d.", worker->WID);
    while(true)
    {
        t_paquete* valoresSerializados = malloc(sizeof(t_paquete));
        valoresSerializados->buffer = malloc(sizeof(t_buffer));
            
        // Recibimos el codigo de operacion
        int bytesRecibidos = recv(fd_conexion, &(valoresSerializados->codigo_operacion), sizeof(int), MSG_WAITALL);
        if(bytesRecibidos == -1)
        {
            log_error(logger_master, "Error de recv() (%s).", strerror(errno));
            free(valoresSerializados->buffer);
            free(valoresSerializados);
            break;
        }
        t_query* query = buscar_query_por_QID(worker->QID_actual);
        if(bytesRecibidos == 0)
        {
            log_warning(logger_master, "Se desconectó un módulo WORKER (WID %d, socket %d).", worker->WID, fd_conexion);
            quitar_worker(worker);
            if(!query || worker->QID_actual == -1)
                log_debug(logger_master, "El Worker no tenía ninguna Query asignada.");
            else
            {
                log_info(logger_master, "## Se desconecta el Worker %d - Se finaliza la Query %d - Cantidad total de Workers: %d", worker->WID, worker->QID_actual, nivel_MP());
                finalizar_query(query, DESCONEXION_WORKER);
                mostrar_queries_activas();
            }
            cerrar_socket(worker->socket, logger_master);
            destruir_worker(worker);
            free(valoresSerializados->buffer);
            free(valoresSerializados);
            break;
        }
        // Recibimos el tamaño del buffer
        if(recv(fd_conexion, &(valoresSerializados->buffer->size), sizeof(uint32_t), MSG_WAITALL) <= 0)
        {
            log_error(logger_master, "Error al recibir tamaño del buffer size.");
            free(valoresSerializados->buffer);
            free(valoresSerializados);
            break;
        }
        valoresSerializados->buffer->stream = malloc(valoresSerializados->buffer->size);

        // Recibimos el contenido del buffer (el stream)
        if(recv(fd_conexion, valoresSerializados->buffer->stream, valoresSerializados->buffer->size, MSG_WAITALL) <= 0)
        {
            log_error(logger_master, "Error al recibir el contenido del buffer stream.");
            free(valoresSerializados->buffer);
            free(valoresSerializados);
            break;
        }
        void* streamAux = valoresSerializados->buffer->stream;

        // Entramos según el opcode
        switch(valoresSerializados->codigo_operacion)
        {
            case LECTURA:
                log_warning(logger_master, "Se recibió una LECTURA del Worker %d.", worker->WID);

                int filetag_length = 0;
                memcpy(&filetag_length, streamAux, sizeof(int));
                streamAux += sizeof(int);

                char* filetag = malloc(filetag_length + 1);
                memcpy(filetag, streamAux, filetag_length);
                filetag[filetag_length] = '\0';
                streamAux += filetag_length;

                int contenido_length = 0;
                memcpy(&contenido_length, streamAux, sizeof(int));
                streamAux += sizeof(int);

                char* contenido = malloc(contenido_length + 1);
                memcpy(contenido, streamAux, contenido_length);
                contenido[contenido_length] = '\0';
                streamAux += contenido_length;

                log_trace(logger_master, "- filetag length: %d", filetag_length);
                log_trace(logger_master, "- filetag: %s", filetag);
                log_trace(logger_master, "- contenido length: %d", contenido_length);
                log_trace(logger_master, "- contenido: %s", contenido);

                if(!query) {
                    log_error(logger_master, "Ojo. La Query vale NULL. Saliendo."); // no deberia pasar nunca esto, pero por las dudas.
                    break;
                }

                if (enviar_lectura_a_QC(query->fd_conexion, filetag, filetag_length, contenido, contenido_length)) {
                    log_info(logger_master, "## Se envía un mensaje de lectura de la Query %d en el Worker %d al Query Control", query->QID, worker->WID);
                }

                free(filetag);
                free(contenido);
                break;
            
            case END_QUERY:
                log_warning(logger_master, "Se recibió un aviso de END del Worker %d.", worker->WID); // como solo logea, con el opcode creo que alcanza.
                log_info(logger_master, "## Se terminó la Query %d en el Worker %d", query->QID, worker->WID);
                finalizar_query(query, INSTRUCCION_END);
                mostrar_queries_activas();
                break;

            case PC_QUERY: // fin de desalojo
                log_warning(logger_master, "Se recibió un aviso de FIN DE DESALOJO del Worker %d.", worker->WID);

                int* stream = (int*)valoresSerializados->buffer->stream;
                int qid_recibido = stream[0];
                int pc_recibido = stream[1];

                log_trace(logger_master, "- QID recibido: %d", qid_recibido);
                log_trace(logger_master, "- PC recibido: %d", pc_recibido);

                if(qid_recibido != query->QID) {
                    log_error(logger_master, "El QID recibido no coincide con el esperado.");
                    break;
                }
                query->program_counter = pc_recibido; // actualiza pc, luego cuando hacemos enviar_query_worker ya esta actualizado ese pc :)
                sem_post(&fin_desalojo);
                break;

            case ERROR_QUERY:
                log_warning(logger_master, "Se recibió un aviso de ERROR DE OPERACION del Worker %d.", worker->WID);
                log_info(logger_master, "## Se terminó la Query %d en el Worker %d", query->QID, worker->WID);
                finalizar_query(query, ERROR_DE_QUERY);
                mostrar_queries_activas();
                break;
                
            default:
                log_error(logger_master, "Codigo de operación inválido.");
                break;
        }
        free(valoresSerializados->buffer->stream);
        free(valoresSerializados->buffer);
        free(valoresSerializados);

        continue; // vuelvo a escuchar mensajes.
    }
}

// ==============================================================================================================================
// ------------------------------------------------------ QUERIES ---------------------------------------------------------------
// ==============================================================================================================================

t_query* crear_query(char* path, int prioridad, int fd_conexion)
{
    t_query* query = malloc(sizeof(t_query));
    query->path = strdup(path); // crea una copia independiente: liberar por fuera al destruir la query.
    query->prioridad = prioridad;
    query->estado = READY; // para que no arranque sin inicializar.
    query->WID_asignado = -1;
    query->fd_conexion = fd_conexion;
    query->program_counter = 0;
    
    pthread_mutex_lock(&mutex_QID);
    query->QID = contador_QID;
    contador_QID++;
    pthread_mutex_unlock(&mutex_QID);

    encolar_en(READY, query); // siempre por defecto arrancan en READY.
    if(strcmp(algoritmo_planificacion, "PRIORIDADES") == 0){    // solo si es por prioridades hay aging
        iniciar_aging_para_query(query);
    }
    return query;
}
// Poscondición: la Query fue creada, con path, prioridad, estado y QID asignados, y encolada en READY.

void imprimir_query(t_query* query, t_log* logger) // dejo el logger como param para que la puedan usar otros módulos.
{
    if(!query || !query->path)
    {
        log_error(logger, "No se pudo leer la Query ingresada (no existe o su path es NULL).");
        return;
    }
    log_trace(logger, "- Query: %p", query);
    log_trace(logger, "- QID: %d", query->QID);
    log_trace(logger, "- path: %s", query->path);
    log_trace(logger, "- prioridad: %d", query->prioridad);
    log_trace(logger, "- estado: %s", estado_query_a_string(query->estado));
    log_trace(logger, "- WID asignado: %d", query->WID_asignado);
    log_trace(logger, "- fd conexión: %d", query->fd_conexion);
    log_trace(logger, "- program counter: %d", query->program_counter);
}

char* estado_query_a_string(t_estado_query estado)
{
    switch(estado)
    {
        case READY:
            return "READY";
        case EXEC:
            return "EXEC";
        case EXIT:
            return "EXIT";
        default:
            break;
    }
    return "ESTADO DESCONOCIDO";
}

// Libera los campos de una Query (por ahora, solo el path).
void destruir_query(void* ptr) // para usarla con list_iterate()
{
    t_query* query = (t_query*)ptr;
    if(!query)
    {
        log_error(logger_master, "No se pudo destruir la Query: no existe o vale NULL.");
        return;
    }
    if(query->path) 
        free(query->path);
    free(query);
}
// Nota: cuándo usaríamos esta función????

// Muestra Queries en READY o EXEC.
void mostrar_queries_activas()
{
	if(list_is_empty(cola_ready) && list_is_empty(cola_exec))
	{
		log_trace(logger_master, "No hay Queries activas.");
		return;
	}
	log_trace(logger_master, "Queries activas:");
	list_iterate(cola_ready, mostrar_query);
    list_iterate(cola_exec, mostrar_query);
}

// Muestra Queries finalizadas.
void mostrar_queries_en_EXIT()
{
    if(list_is_empty(cola_exit))
	{
		log_trace(logger_master, "No hay Queries en EXIT.");
		return;
	}
	log_trace(logger_master, "Queries en EXIT:");
	list_iterate(cola_exit, mostrar_query);
}

void mostrar_query(void* ptr) // para usarla con list_iterate()
{
	t_query* query = (t_query*)ptr;
	if(!query || !query->path)
	{
		log_error(logger_master, "No se pudo leer la Query (no existe o su ID es NULL).");
		return;
	}
	// log_trace(logger_master, "- Query: %p", query);
    log_trace(logger_master, "- QID: %d", query->QID);
    log_trace(logger_master, "- path: %s", query->path);
    log_trace(logger_master, "- prioridad: %d", query->prioridad);
    log_trace(logger_master, "- estado: %s", estado_query_a_string(query->estado));
    if(query->WID_asignado >= 0)
        log_trace(logger_master, "- WID asignado: %d", query->WID_asignado);
    log_trace(logger_master, "- fd conexión: %d", query->fd_conexion);
    log_trace(logger_master, "- program counter: %d", query->program_counter);
    log_trace(logger_master, "----------------------------");
}

void encolar_en(t_estado_query estado, t_query* query)
{
    if(!query)
    {
        log_error(logger_master, "No se pudo encolar: la query no existe o es NULL.");
        return;
    }
    desencolar_de_donde_este(query);
    switch(estado)
    {
        case READY:
            pthread_mutex_lock(&mutex_cola_ready);
            list_add(cola_ready, query);
            pthread_mutex_unlock(&mutex_cola_ready);
            query->estado = READY;
            break;
        
        case EXEC:
            pthread_mutex_lock(&mutex_cola_exec);
            list_add(cola_exec, query);
            pthread_mutex_unlock(&mutex_cola_exec);
            query->estado = EXEC;
            break;

        case EXIT:
            pthread_mutex_lock(&mutex_cola_exit);
            list_add(cola_exit, query);
            pthread_mutex_unlock(&mutex_cola_exit);
            query->estado = EXIT;
            break;
    }
}
// Nota: el sem_post() en cada caso queda por fuera.

void desencolar_de_donde_este(t_query* query)
{
    if(!query)
    {
        log_error(logger_master, "No se pudo desencolar: la query no existe o es NULL.");
        return;
    }
    switch(query->estado)
    {
        case READY:
            pthread_mutex_lock(&mutex_cola_ready);
            list_remove_element(cola_ready, query);
            pthread_mutex_unlock(&mutex_cola_ready);
            break;

        case EXEC:
            pthread_mutex_lock(&mutex_cola_exec);
            list_remove_element(cola_exec, query);
            pthread_mutex_unlock(&mutex_cola_exec);
            break;

        case EXIT:
            pthread_mutex_lock(&mutex_cola_exit);
            list_remove_element(cola_exit, query);
            pthread_mutex_unlock(&mutex_cola_exit);
            break;
    }
}

void finalizar_query(t_query* query, t_codigo_QC_master cod_fin)
{   
    pthread_mutex_lock(&mutex_finalizacion);

    if(!query)
    {
        log_error(logger_master, "No se pudo finalizar la Query ingresada: no existe o vale NULL.");
        return;
    }
    t_worker* worker = buscar_worker_por_WID(query->WID_asignado);
    switch(cod_fin)
    {
        case INSTRUCCION_END:
            log_debug(logger_master, "Finalizando Query %d por instrucción END. Avisando al Query Control.", query->QID);
            enviar_paquete_QC(INSTRUCCION_END, NULL, 0, query->fd_conexion);
            desasignar_query(query, worker);
            //
            if(strcmp(algoritmo_planificacion, "FIFO") == 0)
                sem_post(&hay_worker_libre);
            else if(strcmp(algoritmo_planificacion, "PRIORIDADES") == 0)
                sem_post(&hay_query_en_READY);  // Es necesario para despertar al plani de prioridades
            //
            break;

        case DESCONEXION_QC:
            if(query->estado == EXEC)
            {
                log_debug(logger_master, "La Query estaba en EXEC. Avisando al Worker para que desaloje (WID %d).", query->WID_asignado);
                desalojar_query(query, worker, DESCONEXION); // bloqueante!
                desasignar_query(query, worker);
                //
                if(strcmp(algoritmo_planificacion, "FIFO") == 0)
                    sem_post(&hay_worker_libre);
                else if(strcmp(algoritmo_planificacion, "PRIORIDADES") == 0)
                    sem_post(&hay_query_en_READY);  
                //
            }
            else if(query->estado == EXIT)
            {
                log_warning(logger_master, "LA QUERY %d YA HABIA SIDO FINALIZADA!", query->QID);
            }

            break; // si estaba en READY no hace falta hacer nada más, y si estaba en EXIT directamente no entra por acá.

        case DESCONEXION_WORKER:
            log_debug(logger_master, "Finalizando Query %d por desconexión del Worker. Avisando al Query Control.", query->QID);
            desasignar_query(query, worker);
            enviar_paquete_QC(DESCONEXION_WORKER, NULL, 0, query->fd_conexion);
            break;
        
        case ERROR_DE_QUERY:
            log_debug(logger_master, "Finalizando Query %d por Error en Operaciones. Avisando al Query Control.", query->QID);
            enviar_paquete_QC(ERROR_DE_QUERY, NULL, 0, query->fd_conexion);
            desasignar_query(query, worker);
            //
            if(strcmp(algoritmo_planificacion, "FIFO") == 0)
                sem_post(&hay_worker_libre);
            else if(strcmp(algoritmo_planificacion, "PRIORIDADES") == 0)
                sem_post(&hay_query_en_READY); 
            //
            break;
            
        default:
            break;
    }
    encolar_en(EXIT, query);

    pthread_mutex_unlock(&mutex_finalizacion);

}

void asignar_query(t_query* query, t_worker* worker)
{
    if(query && worker)
    {
        query->WID_asignado = worker->WID;
        worker->QID_actual = query->QID;
        worker->libre = false;
        return;
    }
    log_error(logger_master, "No se pudo asignar: la Query o el Worker valen NULL.");
}
// Actualiza los campos WID_asignado, QID_actual y libre de un par Query-Worker.

void desasignar_query(t_query* query, t_worker* worker)
{
    if(query)
        query->WID_asignado = -1;
    if(worker)
    {
        worker->QID_actual = -1;
        worker->libre = true;
    }
}
// Resetea los campos WID_asignado, QID_actual y libre de un par Query-Worker, whenever possible.

char* codigo_QC_master_a_string(t_codigo_QC_master codigo)
{
    switch(codigo)
    {
        case NUEVA_QUERY:
            return "NUEVA_QUERY";
        case LECTURA_FILE:
            return "LECTURA_FILE";
        case DESCONEXION_WORKER:
            return "DESCONEXION_WORKER";
        case DESCONEXION_QC:
            return "DESCONEXION_QC";
        default:
            break;
    }
    return "CODIGO DESCONOCIDO";
}

char* motivo_desalojo_a_string(t_motivo_desalojo motivo)
{
    switch(motivo)
    {
        case DESCONEXION:
            return "DESCONEXION";
        case PRIORIDAD:
            return "PRIORIDAD";
        default:
            break;
    }
    return "MOTIVO DESCONOCIDO";
}

// Busca una Query por QID en colas de READY y EXEC.
t_query* buscar_query_por_QID(int QID_buscado)
{
    pthread_mutex_lock(&mutex_cola_ready);
    for(int i = 0; i < list_size(cola_ready); i++)
    {
        t_query* query = list_get(cola_ready, i);
        if(query->QID == QID_buscado)
        {
            pthread_mutex_unlock(&mutex_cola_ready);
            return query;
        }
    }
    pthread_mutex_unlock(&mutex_cola_ready);

    // Si no la encuentra en READY, sigue buscando en EXEC
    pthread_mutex_lock(&mutex_cola_exec);
    for(int i = 0; i < list_size(cola_exec); i++)
    {
        t_query* query = list_get(cola_exec, i);
        if(query->QID == QID_buscado)
        {
            pthread_mutex_unlock(&mutex_cola_exec);
            return query;
        }
    }
    pthread_mutex_unlock(&mutex_cola_exec);
    return NULL;
}

// ==============================================================================================================================
// ---------------------------------------------- PLANIFICAR CON FIFO -----------------------------------------------------------
// ==============================================================================================================================

int iniciar_planificador(char* algoritmo_planificacion)
{  
    if(strcmp(algoritmo_planificacion, "FIFO") == 0)
    {    
        pthread_create(&planificador, 0, planificar_por_FIFO, (void*)algoritmo_planificacion);
        return 0;
    }
    if(strcmp(algoritmo_planificacion, "PRIORIDADES") == 0)
    {
        pthread_create(&planificador, 0, planificar_por_prioridades, (void*)algoritmo_planificacion);
        return 0;
    }
    log_error(logger_master, "Algoritmo de planificacion inválido.");
    return -1;
}

void* planificar_por_FIFO(void* arg)
{
    log_debug(logger_master, "Planificador FIFO andando. Esperando Queries en READY y Workers libres.");
    while(1)
    {
        // espera a que haya Queries en READY y Workers libres.
        sem_wait(&hay_query_en_READY);
        sem_wait(&hay_worker_libre);

        // verificación 1: si el semáforo de Queries en READY es > 0 pero en realidad no hay Queries en READY (quedó desactualizado).
        t_query* query = verificar_queries();
        if(!query) continue;

        // verificación 2: si el semáforo de Workers libres es > 0 pero en realidad no hay Workers libres (quedó desactualizado).
        t_worker* worker = verificar_workers();
        if(!worker) continue;

        // pasadas las verificaciones, planificamos.
        log_warning(logger_master, "Hay Query en READY y Worker libre. Planificando con FIFO.");
        encolar_en(EXEC, query);
        asignar_query(query, worker);
        log_debug(logger_master, "FIFO: enviando Query %d al Worker %d.", query->QID, worker->WID);
        enviar_query_worker(query, worker);
    }
    return NULL;
}

t_query* verificar_queries()
{
    pthread_mutex_lock(&mutex_cola_ready);
    if(list_is_empty(cola_ready))
    {
        log_debug(logger_master, "(El semáforo de Queries en READY estaba desactualizado. Decrementando.)");
        pthread_mutex_unlock(&mutex_cola_ready);
        sem_post(&hay_worker_libre); // devolvemos el semáforo de Workers libres a su valor anterior.
        return NULL;
    }
    // si efectivamente hay alguna Query en READY, toma la primera (FIFO).
    t_query* query = list_get(cola_ready, 0);
    pthread_mutex_unlock(&mutex_cola_ready);
    return query;
}

t_worker* verificar_workers()
{
    pthread_mutex_lock(&mutex_workers);
    if(list_is_empty(workers)) // primero chequea que haya Workers.
    {
        log_debug(logger_master, "(El semáforo de Workers libres estaba desactualizado. Decrementando.)");
        pthread_mutex_unlock(&mutex_workers);
        sem_post(&hay_query_en_READY); // devolvemos el semáforo de Queries en READY a su valor anterior.
        return NULL;
    }
    t_worker* worker = seleccionar_worker_libre(); // luego chequea que haya Workers LIBRES y devuelve el primero que encuentre.
    if(worker == NULL)
    {
        log_debug(logger_master, "(El semáforo de Workers libres estaba desactualizado. Decrementando.)");
        pthread_mutex_unlock(&mutex_workers);
        sem_post(&hay_query_en_READY); // devolvemos el semáforo de Queries en READY a su valor anterior.
        return NULL;
    }
    pthread_mutex_unlock(&mutex_workers);
    return worker;
}

void enviar_query_worker(t_query* query, t_worker* worker)
{
    t_paquete* paquete = crear_paquete();
    paquete->codigo_operacion = QUERY;

    int path_len = strlen(query->path) + 1;
    agregar_a_paquete(paquete, &path_len, sizeof(int)); // primero la longitud
    agregar_a_paquete(paquete, query->path, path_len); // luego el contenido
    agregar_a_paquete(paquete, &(query->QID), sizeof(int));
    agregar_a_paquete(paquete, &(query->program_counter), sizeof(int));

    enviar_paquete(paquete, worker->socket, logger_master);
    eliminar_paquete(paquete);
}

// ==============================================================================================================================
// ------------------------------------------- PLANIFICAR CON PRIORIDADES -------------------------------------------------------
// ==============================================================================================================================

void iniciar_aging_para_query(t_query* query) {
    pthread_t hilo;
    pthread_create(&hilo, NULL, aging_individual, query);
    pthread_detach(hilo);
}

void* aging_individual(void* arg) {
    t_query* query = (t_query*) arg;

    while (1) {
        usleep(tiempo_aging * 1000);

        pthread_mutex_lock(&mutex_cola_ready);
        // verifico que sigue en READY
        if (query->estado != READY) {
            pthread_mutex_unlock(&mutex_cola_ready);
            break;
        }
        if (query->prioridad > 0) {
            int anterior = query->prioridad;
            query->prioridad--;
            log_info(logger_master, "## %d Cambio de prioridad: %d - %d", query->QID, anterior, query->prioridad);
            sem_post(&hay_query_en_READY); // para despertar al plani de prio!!!! PROBAR.
        }
        pthread_mutex_unlock(&mutex_cola_ready);
    }
    return NULL;
}

void* planificar_por_prioridades(void* arg) {
    log_debug(logger_master, "Planificador PRIORIDADES andando. Esperando Queries en READY y Workers libres.");

    while (1) {
        sem_wait(&hay_query_en_READY);

        pthread_mutex_lock(&mutex_cola_ready);
        if (list_is_empty(cola_ready)) {
            pthread_mutex_unlock(&mutex_cola_ready);
            sem_post(&hay_worker_libre);
            continue;
        }

        // Buscar la query de mayor prioridad (menor número)
        int idx_mayor_prio = 0;
        int mejor_prio = ((t_query*)list_get(cola_ready, 0))->prioridad;
        for (int i = 1; i < list_size(cola_ready); i++) {
            t_query* q = list_get(cola_ready, i);
            if (q->prioridad < mejor_prio) {
                mejor_prio = q->prioridad;
                idx_mayor_prio = i;
            }
        }
        t_query* query = list_get(cola_ready, idx_mayor_prio);
        pthread_mutex_unlock(&mutex_cola_ready);

        // Buscar worker libre o desalojar uno si corresponde
        pthread_mutex_lock(&mutex_workers);
        t_worker* worker = seleccionar_worker_libre();
        pthread_mutex_unlock(&mutex_workers);

        if (!worker) {
            // Buscar worker ejecutando query de menor prioridad
            pthread_mutex_lock(&mutex_cola_exec);
            t_query* victima = NULL;
            t_worker* worker_victima = NULL;
            int peor_prio = -1;
            for (int i = 0; i < list_size(cola_exec); i++) {
                t_query* q = list_get(cola_exec, i);
                if (!victima || q->prioridad > peor_prio) {
                    victima = q;
                    peor_prio = q->prioridad;
                }
            }
            pthread_mutex_unlock(&mutex_cola_exec);

            if (victima && victima->prioridad > query->prioridad) {
                // Desalojar victima
                worker_victima = buscar_worker_por_WID(victima->WID_asignado);
                if (worker_victima) {
                    log_debug(logger_master, "Se desaloja la Query %d (%d) y comienza a ejecutar la Query %d (%d) en el Worker %d",victima->QID, victima->prioridad, query->QID, query->prioridad, worker_victima->WID);

                    if (desalojar_query(victima, worker_victima, PRIORIDAD) != 0) {
                        log_error(logger_master, "Error al desalojar la Query %d en el Worker %d", victima->QID, worker_victima->WID);
                        continue;
                    }
                    encolar_en(READY, victima);
                    iniciar_aging_para_query(victima);

                    worker_victima->libre = true;
                    worker = worker_victima;
                }
            }
        }

        if (!worker) {
            // log_error(logger_master, "No se encontró Worker libre ni se pudo desalojar.");
            continue;
        } // si no hay worker libre ni se pudo desalojar (xq no correspondía), simplemente salimos con continue.

        encolar_en(EXEC, query);
        asignar_query(query, worker);
        enviar_query_worker(query, worker);
        log_info(logger_master, "## Se envía la Query %d al Worker %d", query->QID, worker->WID);
        mostrar_query(query);
    }
    return NULL;
}

// Bloqueante: hace sem_wait(&fin_desalojo).
int desalojar_query(t_query* query, t_worker* worker, t_motivo_desalojo motivo)
{
    log_debug(logger_master,"[DESALOJO] Preparando desalojo de QID=%d en Worker=%d", query->QID, worker->WID);
    // Crear paquete de desalojo con QID
    t_paquete* paquete = crear_paquete();
    paquete->codigo_operacion = DESALOJO;
    agregar_a_paquete(paquete, &(query->QID), sizeof(int));
    enviar_paquete(paquete, worker->socket, logger_master);
    eliminar_paquete(paquete);
    log_debug(logger_master, "[DESALOJO] Paquete DESALOJO enviado al Worker %d. Esperando respuesta...", worker->WID);

    sem_wait(&fin_desalojo);
    log_info(logger_master, "## Se desaloja la Query %d del Worker %d - Motivo: %s", query->QID, worker->WID, motivo_desalojo_a_string(motivo));
    return 0;
}

// ==============================================================================================================================
// ----------------------------------------------------- WORKERS ----------------------------------------------------------------
// ==============================================================================================================================

t_worker* crear_worker(int WID, int fd_conexion) {
    t_worker* worker = malloc(sizeof(t_worker));
    if(worker == NULL) {
        log_error(logger_master, "Error al asignar memoria para nuevo Worker.");
        return NULL;
    }
    worker->WID = WID;
    worker->socket = fd_conexion;
    worker->libre = true;
    worker->QID_actual = -1;
    cargar_worker(worker);
    return worker;
}

void cargar_worker(t_worker* worker) {
    if(!worker)
    {
        log_error(logger_master, "No se pudo cargar el worker ingresado (no existe o vale NULL).");
        return;
    }
    pthread_mutex_lock(&mutex_workers);
    list_add(workers, worker);
    pthread_mutex_unlock(&mutex_workers);
}

// Como un método de consulta, devuelve el valor actualizado cuando se lo llama.
int nivel_MP()
{
    pthread_mutex_lock(&mutex_workers);
    int nivel_MP = list_size(workers);
    pthread_mutex_unlock(&mutex_workers);
    return nivel_MP;
}

void mostrar_workers()
{
	if(list_is_empty(workers))
	{
		log_trace(logger_master, "No hay Workers en el sistema.");
		return;
	}
	log_trace(logger_master, "Workers en sistema:");
	list_iterate(workers, mostrar_worker);
}

void mostrar_worker(void* ptr)
{
	t_worker* worker = (t_worker*)ptr;
	if(!worker)
	{
		log_error(logger_master, "No se pudo leer el Worker (no existe o es NULL).");
		return;
	}
	// log_trace(logger_master, "- Worker: %p", worker);
    log_trace(logger_master, "- WID: %d", worker->WID);
    log_trace(logger_master, "- socket: %d", worker->socket);
    if(worker->libre)
        log_trace(logger_master, "- libre: sí");
    else
    {
        log_trace(logger_master, "- libre: no");
        log_trace(logger_master, "- QID actual: %d", worker->QID_actual);
    }
    log_trace(logger_master, "----------------------------");
}

// Helper para buscar worker por WID
t_worker* buscar_worker_por_WID(int WID) {
    pthread_mutex_lock(&mutex_workers);
    for (int i = 0; i < list_size(workers); i++) {
        t_worker* w = list_get(workers, i);
        if (w->WID == WID) {
            pthread_mutex_unlock(&mutex_workers);
            return w;
        }
    }
    pthread_mutex_unlock(&mutex_workers);
    return NULL;
}

t_worker* seleccionar_worker_libre() {
    t_worker* worker_libre = NULL;

    for (int i = 0; i < list_size(workers); i++) {
        t_worker* w = list_get(workers, i);
        if (w->libre) {
            w->libre = false;   // lo marco como ocupado
            worker_libre = w;
            break;
        }
    }
    return worker_libre; // puede ser NULL si no hay ninguno libre
}

void destruir_worker(t_worker* worker)
{
    if(!worker)
    {
        log_error(logger_master, "No se pudo destruir el Worker ingresado (no existe o vale NULL).");
        return;
    }
    free(worker);
}

void quitar_worker(t_worker* worker)
{
    if(!worker){
        log_error(logger_master, "No se pudo quitar el Worker ingresado (no existe o vale NULL).");
        return;
    }
    pthread_mutex_lock(&mutex_workers);
    list_remove_element(workers, worker);  // solo lo saca de la lista, no lo destruye
    pthread_mutex_unlock(&mutex_workers);
}

