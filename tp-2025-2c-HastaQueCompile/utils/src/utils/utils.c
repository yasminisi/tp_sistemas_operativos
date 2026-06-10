#include "utils.h"

/* FUNCIONES SOCKET */
int crear_conexion(char* ip, char* puerto, t_log * unLogger, char * conectado)
{
    struct addrinfo hints;
    struct addrinfo* server_info;

    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;

    getaddrinfo(ip, puerto, &hints, &server_info);

    int socket_cliente = socket(server_info->ai_family,
                                server_info->ai_socktype,
                                server_info->ai_protocol);

    if (connect(socket_cliente, server_info->ai_addr, server_info->ai_addrlen) != 0)
    {
        log_error(unLogger, "No se pudo conectar al servidor.");
        return -1;
    }

    log_debug(unLogger, "Conectado al servidor %s", conectado);

    freeaddrinfo(server_info);

    return socket_cliente;
}

int iniciar_servidor(char* puerto, t_log* logger) 
{
	struct addrinfo hints, *server_info;
	memset(&hints, 0, sizeof(hints));
	hints.ai_family = AF_INET;
	hints.ai_socktype = SOCK_STREAM;
	hints.ai_flags = AI_PASSIVE;

	if(getaddrinfo(NULL, puerto, &hints, &server_info) != 0)
	{
		log_error(logger, "Error de getaddrinfo() (%s).", strerror(errno));
        return -1;
	}
	int fd_escucha = socket(server_info->ai_family,
                    		server_info->ai_socktype,
                        	server_info->ai_protocol);
	if(fd_escucha == -1)
    {
        log_error(logger, "Error de socket() (%s).", strerror(errno));
		freeaddrinfo(server_info);
        return -1;
    }
	setsockopt(fd_escucha, SOL_SOCKET, SO_REUSEPORT, &(int){1}, sizeof(int));

	if(bind(fd_escucha, server_info->ai_addr, server_info->ai_addrlen) == -1)
	{
        log_error(logger, "Error de bind() (%s).", strerror(errno));
        freeaddrinfo(server_info);
		close(fd_escucha);
        return -1;
    }
	if(listen(fd_escucha, SOMAXCONN) == -1)
	{
        log_error(logger, "Error de listen() (%s).", strerror(errno));
        freeaddrinfo(server_info);
		close(fd_escucha);
        return -1;
    }
	freeaddrinfo(server_info);
	return fd_escucha;
}

int esperar_cliente(int socket_servidor, t_log * unLogger)
{
    struct sockaddr_in dir_cliente;
    socklen_t tam_direccion = sizeof(struct sockaddr_in);
    int socket_cliente = accept(socket_servidor, (void*)&dir_cliente, &tam_direccion);

    if (socket_cliente != -1)
        log_info(unLogger, "Cliente conectado en canal");
    else
        log_error(unLogger, "Error al aceptar cliente en canal");

    return socket_cliente;
}

// Versión alternativa de esperar_cliente(). Se puede dejar una de las dos...
int esperar_cliente_BIS(int fd_escucha, t_log* logger)
{
	int fd_conexion = accept(fd_escucha, NULL, NULL);
	if(fd_conexion == -1)
	{
		log_error(logger, "Error de accept() (%s).", strerror(errno));
		return -1;
	}
	return fd_conexion;
}

void liberar_conexion(int socket_cliente, t_log * unLogger)
{
    close(socket_cliente);
    log_debug(unLogger, "Se cerró la conexión con socket %d.", socket_cliente);
}

void cerrar_socket(int fd_socket, t_log* logger)
{
	if(fd_socket != -1)
		if(close(fd_socket) == -1)
			log_error(logger, "Error de close() (%s).", strerror(errno));
}
// Intenta cerrar un socket con logeo de error, o no hace nada si el socket no era válido.


/* FUNCIONES PAQUETE */
t_paquete* crear_paquete(void)
{
    t_paquete* paquete = malloc(sizeof(t_paquete));
    paquete->codigo_operacion = PAQUETE;
    paquete->buffer = malloc(sizeof(t_buffer));
    paquete->buffer->size = 0;
    paquete->buffer->stream = NULL;
    return paquete;
}

void agregar_a_paquete(t_paquete* paquete, void* valor, int tamanio)
{
    paquete->buffer->stream = realloc(paquete->buffer->stream, paquete->buffer->size + tamanio);
    memcpy(paquete->buffer->stream + paquete->buffer->size, valor, tamanio);
    paquete->buffer->size += tamanio;
}

void* serializar_paquete(t_paquete* paquete, int bytes)
{
    void* magic = malloc(bytes);
    int offset = 0;

    memcpy(magic + offset, &(paquete->codigo_operacion), sizeof(op_code));
    offset += sizeof(op_code);
    memcpy(magic + offset, &(paquete->buffer->size), sizeof(int));
    offset += sizeof(int);
    memcpy(magic + offset, paquete->buffer->stream, paquete->buffer->size);

    return magic;
}

void enviar_paquete(t_paquete* paquete, int socket_cliente, t_log * unLogger)
{
    int bytes = paquete->buffer->size + sizeof(op_code) + sizeof(int);
    void* a_enviar = serializar_paquete(paquete, bytes);

    send(socket_cliente, a_enviar, bytes, 0);
    free(a_enviar);

    // log_debug(unLogger, "Paquete enviado con tamaño %d bytes.", bytes);
}

t_paquete* recibir_paquete(int unSocket, t_log * unLogger, int bloqueo)
{
    t_paquete* valoresSerializados = malloc(sizeof(t_paquete));
    valoresSerializados->buffer = malloc(sizeof(t_buffer));
        
    // Recibimos el codigo de operacion
    int bytesRecibidos = 0;
    if(bloqueo) bytesRecibidos = recv(unSocket, &(valoresSerializados->codigo_operacion), sizeof(int), MSG_WAITALL);
    if(!bloqueo) bytesRecibidos = recv(unSocket, &(valoresSerializados->codigo_operacion), sizeof(int), MSG_DONTWAIT);

    if (bytesRecibidos <= 0 && bloqueo)
    {
        // El otro lado cerró la conexión o hubo un error
        log_error(unLogger,"La conexión fue cerrada del otro lado o hubo un error.");
        free(valoresSerializados->buffer);
        free(valoresSerializados);
        return NULL;
    }

    if (bytesRecibidos <= 0 && !bloqueo)
    {
        // El otro lado cerró la conexión o hubo un error
        log_error(unLogger,"La conexión fue cerrada del otro lado o hubo un error.");
        free(valoresSerializados->buffer);
        free(valoresSerializados);
        return NULL;
    }

    // Recibir el tamaño del buffer
    if (recv(unSocket, &(valoresSerializados->buffer->size), sizeof(uint32_t), MSG_WAITALL) <= 0) {
        log_error(unLogger, "Error al recibir tamaño del buffer size");
        free(valoresSerializados->buffer);
        free(valoresSerializados);
        return NULL;
    }

    valoresSerializados->buffer->stream = malloc(valoresSerializados->buffer->size);

    if (recv(unSocket, valoresSerializados->buffer->stream, valoresSerializados->buffer->size, MSG_WAITALL) <= 0) {
        log_error(unLogger, "Error al recibir el contenido del buffer stream");
        free(valoresSerializados->buffer);
        free(valoresSerializados);
        return NULL;
    }

    return valoresSerializados;
}

void enviarBuffer(t_buffer* buffer, int instruccion, int unSocket)
{
    // Creo Paquete para enviar
    t_paquete* paquete = crear_paquete();
    paquete->codigo_operacion = instruccion;
    paquete->buffer = buffer;
    uint32_t desplazamiento = 0;

    // Crear el stream final para enviar el socket
    void* streamAEnviar = malloc(buffer->size + sizeof(int) + sizeof(uint32_t));
    desplazamiento = 0;
    memcpy (streamAEnviar + desplazamiento, &(paquete->codigo_operacion), sizeof(int)); // op code
    desplazamiento += sizeof(int);
    memcpy (streamAEnviar + desplazamiento, &(paquete->buffer->size), sizeof(uint32_t)); //size
    desplazamiento += sizeof(uint32_t);
    memcpy (streamAEnviar + desplazamiento, paquete->buffer->stream, paquete->buffer->size); // buffer

    send(unSocket, streamAEnviar, (sizeof(int) + paquete->buffer->size + sizeof(uint32_t)), 0);

    free(streamAEnviar);

    eliminar_paquete(paquete);

}

void eliminar_paquete(t_paquete* paquete)
{
    free(paquete->buffer->stream);
    free(paquete->buffer);
    free(paquete);
}

/* FUNCIONES MSJ */
void enviar_mensaje(char* mensaje, int socket_cliente, t_log * unLogger)
{
    t_paquete* paquete = crear_paquete();
    agregar_a_paquete(paquete, mensaje, strlen(mensaje) + 1);
    enviar_paquete(paquete, socket_cliente, unLogger);
    eliminar_paquete(paquete);
    log_info(unLogger, "Mensaje enviado: %s", mensaje);
}

char* recibir_mensaje(int socket_cliente, t_log * unLogger)
{
    int size;
    recv(socket_cliente, &size, sizeof(int), MSG_WAITALL);
    char* buffer = malloc(size);
    recv(socket_cliente, buffer, size, MSG_WAITALL);
    log_info(unLogger, "Mensaje recibido: %s", buffer);
    return buffer;
}

/* FUNCIONES HANDSHAKE */

int recibir_cod_HS(t_codigo_HS cod_esperado, t_codigo_HS cod_a_enviar, int fd_conexion, t_log* logger)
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
    t_codigo_HS cod_respuesta = HS_ERROR;
    if(cod_recibido != cod_esperado)
    {
        if(send(fd_conexion, &cod_respuesta, sizeof(t_codigo_HS), 0) == -1)
        {
            log_error(logger, "Error de send() (%s).", strerror(errno));
            return -1;
        }
        log_error(logger, "Codigo de cliente invalido (se esperaba %s pero se recibió %s).", codigo_HS_a_string(cod_esperado), codigo_HS_a_string(cod_recibido));
        return -1;
    }
    else cod_respuesta = cod_a_enviar;
    if(send(fd_conexion, &cod_respuesta, sizeof(t_codigo_HS), 0) == -1)
    {
        log_error(logger, "Error de send() (%s).", strerror(errno));
        return -1;
    }
    return 0;
}

int enviar_cod_HS(t_codigo_HS cod_esperado, t_codigo_HS cod_a_enviar, int fd_conexion, t_log* logger)
{
    if(send(fd_conexion, &cod_a_enviar, sizeof(t_codigo_HS), 0) == -1)
    {
        log_error(logger, "Error de send() (%s).", strerror(errno));
        return -1;
    }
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
    if(cod_recibido != cod_esperado)
    {
        log_error(logger, "Codigo de servidor invalido (se esperaba %s pero se recibió %s).", codigo_HS_a_string(cod_esperado), codigo_HS_a_string(cod_recibido));
        return -1;
    }
    return 0;
}

char* codigo_HS_a_string(t_codigo_HS cod_HS)
{
    switch(cod_HS)
    {
        case HS_ERROR:
            return "HS_ERROR";
        case QUERY_CONTROL:
            return "QUERY_CONTROL";
        case MASTER:
            return "MASTER";
        case WORKER:
            return "WORKER";
        case STORAGE:
            return "STORAGE";
        default:
            break;
    }
    return "CODIGO_DESCONOCIDO";
}

/* ENVIO Y RECEPCION DE DATOS SIMPLES */

int enviar_string(char* a_enviar, int fd_conexion, t_log* logger)
{
	int enviados = send(fd_conexion, a_enviar, strlen(a_enviar)+1, 0);
    if(enviados == -1)
    {
        log_error(logger, "Error de send() (%s).", strerror(errno));
        return -1;
    }
    // log_debug(logger, "Se enviaron %d bytes.", enviados);
	return 0;
}

int enviar_int(int a_enviar, int fd_conexion, t_log* logger)
{
	int* buffer = malloc(sizeof(int));
    *buffer = a_enviar;
    int enviados = send(fd_conexion, buffer, sizeof(int), 0);
    if(enviados == -1)
    {
        log_error(logger, "Error de send() (%s).", strerror(errno));
        free(buffer);
        return -1;
    }
    // log_debug(logger, "Se enviaron %d bytes.", enviados);
    free(buffer);
	return 0;
}

char* recibir_string(int fd_conexion, t_log* logger)
{
	char buffer[50];
	int recibidos = recv(fd_conexion, buffer, 50 - 1, 0);
	if(recibidos == -1)
	{
		log_error(logger, "Error de recv() (%s).", strerror(errno));
		return NULL;
	}
	if(recibidos == 0)
    {
        log_error(logger, "Error de recv() (El remitente cerro la conexion).");
        return NULL;
    }
    // log_debug(logger, "Se recibieron %d bytes.", recibidos);
	char* string_recibido = strdup(buffer); // liberar por fuera cuando ya no se lo necesite.
	if(!string_recibido)
	{
		log_error(logger, "Error de strdup().");
        return NULL;
	}
	return string_recibido;
}

int recibir_int(int fd_conexion, t_log* logger)
{
	int buffer = -1;
	int recibidos = recv(fd_conexion, &buffer, sizeof(int), 0);
	if(recibidos == -1)
	{
		log_error(logger, "Error de recv() (%s).", strerror(errno));
		return -1;
	}
	if(recibidos == 0) 
    {
        log_error(logger, "Error de recv() (El remitente cerro la conexion).");
        return -1;
    }
    // log_debug(logger, "Se recibieron %d bytes.", recibidos);
	return buffer;
}