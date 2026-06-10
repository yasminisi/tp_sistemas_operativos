#ifndef UTILS_H_
#define UTILS_H_

#include <stdio.h>
#include <stdlib.h>
#include <signal.h>
#include <unistd.h>
#include <sys/socket.h>
#include <netdb.h>
#include <string.h>
#include <commons/log.h>
#include <commons/config.h>
#include <pthread.h>
#include <commons/string.h>
#include <commons/collections/dictionary.h>
#include <errno.h>

typedef enum{
	MENSAJE,
	PAQUETE
} op_code;

typedef struct{
	int size;
	void* stream;
} t_buffer;

typedef struct{
	int codigo_operacion;
	t_buffer* buffer;
} t_paquete;

typedef enum{
	HS_ERROR = -1,
	HS_OK,
	QUERY_CONTROL,
	MASTER,
	WORKER,
	STORAGE
} t_codigo_HS;

typedef enum{
	NUEVA_QUERY,
	LECTURA_FILE,
	INSTRUCCION_END,
	ERROR_DE_QUERY,
	DESCONEXION_WORKER,
	DESCONEXION_QC
} t_codigo_QC_master;

/* NOTA: Agrego las variables t_log * unLogger, char * conectado
para que se pueda usar el logger que tiene adentro la funcion
el logger que tenia antes funciona para el TP0 pero vamos a 
generalizar para que lo usemos todos */

/* Funciones Socket */
int crear_conexion(char* ip, char* puerto, t_log * unLogger, char * conectado);
int iniciar_servidor(char* puerto, t_log* logger);
int esperar_cliente(int socket_servidor, t_log * unLogger);
int esperar_cliente_BIS(int, t_log*);
void liberar_conexion(int socket_cliente, t_log * unLogger);
void cerrar_socket(int, t_log*);

/* Funciones Paquete */
t_paquete* crear_paquete(void);
void agregar_a_paquete(t_paquete* paquete, void* valor, int tamanio);
void* serializar_paquete(t_paquete* paquete, int bytes);
void enviar_paquete(t_paquete* paquete, int socket_cliente, t_log * unLogger);
t_paquete* recibir_paquete(int unSocket, t_log * unLogger, int bloqueo);
void eliminar_paquete(t_paquete* paquete);
void enviarBuffer(t_buffer* buffer, int instruccion, int unSocket);

/* Funciones MSJ */
void enviar_mensaje(char* mensaje, int socket_cliente, t_log * unLogger);
char* recibir_mensaje(int socket_cliente, t_log * unLogger);

/* Funciones Handshake */
int recibir_cod_HS(t_codigo_HS cod_esperado, t_codigo_HS cod_a_enviar, int fd_conexion, t_log* logger);
int enviar_cod_HS(t_codigo_HS cod_esperado, t_codigo_HS cod_a_enviar, int fd_conexion, t_log* logger);
char* codigo_HS_a_string(t_codigo_HS);

/* Envio y recepcion de datos simples */
int enviar_string(char*, int, t_log*);
int enviar_int(int, int, t_log*);
char* recibir_string(int, t_log*);
int recibir_int(int, t_log*);

#endif /* UTILS_H_ */