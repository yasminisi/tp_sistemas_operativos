#include "utilsQueryControl.h"

t_log* logger_query = NULL;
t_log* logger_obligatorio_query = NULL;
t_config* config_query = NULL;

int fd_conexion = -1;

char* IP_master_QC = NULL;
char* puerto_master_QC = NULL;
char* query_log_level = NULL;

parametros_query parametros;

void iniciar_conexion_con_master()
{
    fd_conexion = crear_conexion(IP_master_QC, puerto_master_QC, logger_obligatorio_query, "MASTER");

    if (fd_conexion == -1) {
        log_error(logger_obligatorio_query, "Abortando envío.");
        exit(EXIT_FAILURE); 
    }
    if(enviar_cod_HS(MASTER, QUERY_CONTROL, fd_conexion, logger_query) == -1)
    {
        log_error(logger_query, "Error en el handshake. Finalizando conexión.");
        cerrar_socket(fd_conexion, logger_query);
        exit(EXIT_FAILURE);   
    }
    log_info(logger_obligatorio_query, "## Conexión al Master exitosa. IP: %s, Puerto: %s.", IP_master_QC, puerto_master_QC);
    
    if(esperar_confirmacion(fd_conexion, logger_query) == -1)
    {
        log_error(logger_query, "Comunicación rechazada. Finalizando conexión.");
        return;
    }
    log_debug(logger_query, "Confirmación recibida. Iniciando comunicación.");
    enviar_query_master();

    log_info(logger_obligatorio_query, "## Solicitud de ejecución de Query: %s, prioridad: %d", parametros.path_query, parametros.prioridad);

    return;
}

int esperar_confirmacion(int fd_conexion, t_log* logger)
{
    t_codigo_HS cod_recibido = HS_ERROR;
    int bytes_recibidos = recv(fd_conexion, &cod_recibido, sizeof(t_codigo_HS), MSG_WAITALL);
    if(bytes_recibidos == -1)
    {
        log_error(logger, "Error de recv() (%s).", strerror(errno));
        return -1;
    }
    if(bytes_recibidos == 0)
    {
        log_error(logger, "Error de recv() (El remitente cerro la conexion).");
        return -1;
    }
    if(cod_recibido != HS_OK)
        return -1;
    return 0;
}

void enviar_query_master()
{
    t_paquete* paquete = crear_paquete();
    paquete->codigo_operacion = NUEVA_QUERY;

    int path_query_len = strlen(parametros.path_query) + 1;
    agregar_a_paquete(paquete, &path_query_len, sizeof(int)); // primero el tamaño del path
    agregar_a_paquete(paquete, parametros.path_query, path_query_len); // luego el path
    agregar_a_paquete(paquete, &parametros.prioridad, sizeof(int)); // luego la prioridad

    enviar_paquete(paquete, fd_conexion, logger_query);
    eliminar_paquete(paquete);
}

void* escuchar_mensajes_master(void* arg) {
    while (procesar_mensaje_master());  // Para que finalice correctamente
    return NULL;
}

bool procesar_mensaje_master()
{   
    // recibir codigo de operacion siempre
    t_codigo_QC_master cod_recibido;
    int recibidos = recv(fd_conexion, &cod_recibido, sizeof(int), 0); // bloqueante.
    if(recibidos == -1){
        log_error(logger_query, "Error de recv() (%s).", strerror(errno));
        return false;
    }
    if(recibidos == 0){
        log_warning(logger_query, "El servidor (Master) cerró la conexión. Finalizando programa.");
        return false;
    }

    // recibir el tamanio del buffer
    uint32_t buffer_size = 0;
    recibidos = recv(fd_conexion, &buffer_size, sizeof(uint32_t), MSG_WAITALL);
    if (recibidos <= 0){
        log_error(logger_query, "Error de recv() al leer buffer_size (%s).", strerror(errno));
        return false;
    }
    log_debug(logger_query, "Tamanio de buffer recibido: %u", buffer_size);

    // si hay buffer, recibirlo completo
    void* buffer = NULL;
    if (buffer_size > 0){
        buffer = malloc(buffer_size);
        if (!buffer){
            log_error(logger_query, "No se pudo reservar memoria para buffer (size=%u).", buffer_size);
            return false;
        }

        recibidos = recv(fd_conexion, buffer, buffer_size, MSG_WAITALL);
        if (recibidos <= 0){
            log_error(logger_query, "Error de recv() al leer buffer (%s).", strerror(errno));
            free(buffer);
            return false;
        }
        log_debug(logger_query, "Buffer de %u bytes recibido correctamente.", buffer_size);
    }

    // procesar segun el opcode
    switch(cod_recibido)
    {
        case LECTURA_FILE:
        {
            if (buffer_size == 0 || buffer == NULL){
                log_error(logger_query, "LECTURA_FILE recibido sin contenido");
                return true;
            }

            // Deserializacion
            char* p = (char*)buffer;
            uint32_t bytes_restantes = buffer_size;
            int filetag_length = 0;

            // filetag_length
            if (bytes_restantes < sizeof(int)){
                log_error(logger_query, "falta filetag_length");
                return true;
            }
            memcpy(&filetag_length, p, sizeof(int));
            p += sizeof(int);
            bytes_restantes -= sizeof(int);

            if (filetag_length <= 0 || (uint32_t)filetag_length > bytes_restantes){
                log_error(logger_query, "filetag_length invalido: %d (bytes_restantes=%u)", filetag_length, bytes_restantes);
                return true;
            }

            // filetag
            char* filetag = malloc(filetag_length + 1);
            if (!filetag){
                log_error(logger_query, "Fallo malloc para filetag (len=%d)", filetag_length);
                return true;
            }
            memcpy(filetag, p, filetag_length);
            filetag[filetag_length] = '\0';
            p += filetag_length;
            bytes_restantes -= filetag_length;

            // contenido_length
            if (bytes_restantes < sizeof(int)){
                log_error(logger_query, "falta contenido_length");
                free(filetag);
                return true;
            }
            int contenido_length = 0;
            memcpy(&contenido_length, p, sizeof(int));
            p += sizeof(int);
            bytes_restantes -= sizeof(int);

            if (contenido_length < 0 || (uint32_t)contenido_length > bytes_restantes){
                log_error(logger_query, "contenido_length invalido: %d (bytes_restantes=%u)", contenido_length, bytes_restantes);
                free(filetag);
                return true;
            }

            // contenido
            char* contenido = malloc(contenido_length + 1);
            if (!contenido){
                log_error(logger_query, "Fallo malloc para contenido (len=%d)", contenido_length);
                free(filetag);
                return true;
            }
            memcpy(contenido, p, contenido_length);
            contenido[contenido_length] = '\0';

            log_trace(logger_query, "Lectura realizada:");
            log_trace(logger_query, "- filetag_length: %d", filetag_length);
            log_trace(logger_query, "- filetag: %s", filetag);
            log_trace(logger_query, "- contenido_length: %d", contenido_length);
            log_trace(logger_query, "- contenido: %s", contenido);
        
            log_info(logger_query, "## Lectura realizada: filetag: %s, contenido: %s", filetag, contenido);

            free(filetag);
            free(contenido);
            free(buffer);

            return true;
        }
        case INSTRUCCION_END:
            log_info(logger_query, "## Query Finalizada - END");
            cerrar_socket(fd_conexion, logger_query);
            return false;

        case DESCONEXION_WORKER:
            log_info(logger_query, "## Query Finalizada - DESCONEXION DEL WORKER");
            cerrar_socket(fd_conexion, logger_query);
            return false;

        case ERROR_DE_QUERY:
            log_info(logger_query, "## Query Finalizada - ERROR DE OPERACION DE QUERY");
            cerrar_socket(fd_conexion, logger_query);
            return false;

        default:
            log_error(logger_query, "Código de operación inválido.");
            cerrar_socket(fd_conexion, logger_query);
            return false;
    }
}

void recibir_lectura_de_master(int fd_master)
{
    int filetag_length;
    if (recv(fd_master, &filetag_length, sizeof(int), MSG_WAITALL) <= 0) {
        log_error(logger_query, "Error recibiendo filetag_length");
        return;
    }

    char* filetag = malloc(filetag_length);
    if (recv(fd_master, filetag, filetag_length, MSG_WAITALL) <= 0) {
        log_error(logger_query, "Error recibiendo filetag");
        free(filetag);
        return;
    }

    int contenido_length;
    if (recv(fd_master, &contenido_length, sizeof(int), MSG_WAITALL) <= 0) {
        log_error(logger_query, "Error recibiendo contenido_length");
        free(filetag);
        return;
    }

    char* contenido = malloc(contenido_length);
    if (recv(fd_master, contenido, contenido_length, MSG_WAITALL) <= 0) {
        log_error(logger_query, "Error recibiendo contenido");
        free(filetag);
        free(contenido);
        return;
    }

    log_info(logger_query, "Lectura recibida del Master:");
    log_info(logger_query, "  filetag_length: %d", filetag_length);
    log_info(logger_query, "  filetag: %s", filetag);
    log_info(logger_query, "  contenido_length: %d", contenido_length);
    log_info(logger_query, "  contenido: %s", contenido);

    free(filetag);
    free(contenido);
}

void iniciar_parametros_QC()
{
    config_query = config_create("./query.config");
    logger_query = log_create("query_logs.log", "query", 1, LOG_LEVEL_TRACE);
    logger_obligatorio_query = log_create("query_log_obligatorio.log", "query", 1, LOG_LEVEL_INFO);
    IP_master_QC = config_get_string_value(config_query,"IP_MASTER");
    puerto_master_QC = config_get_string_value(config_query,"PUERTO_MASTER");
    query_log_level = config_get_string_value(config_query,"LOG_LEVEL");
}

void terminar_programa()
{
    liberar_conexion(fd_conexion, logger_query);
    log_destroy(logger_query);
    log_destroy(logger_obligatorio_query);
	config_destroy(config_query);
}