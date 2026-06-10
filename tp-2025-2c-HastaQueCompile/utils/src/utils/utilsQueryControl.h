#ifndef UTILSQUERYCONTROL_H_
#define UTILSQUERYCONTROL_H_

#include <utils/utils.h>
#include <commons/log.h>
#include <commons/config.h>
#include <commons/string.h>
#include <commons/collections/dictionary.h>
#include <commons/collections/list.h>
#include <pthread.h>

typedef struct {
    char* path_config;
    char* path_query;
    int prioridad;
} parametros_query;

extern t_log* logger_query;
extern t_log* logger_obligatorio_query;
extern t_config* config_query;

extern int fd_conexion_con_server_master;

extern char* IP_master_QC;
extern char* puerto_master_QC;
extern char* query_log_level;

extern parametros_query parametros;

void iniciar_parametros_QC(void);
void iniciar_conexion_con_master(void);
int esperar_confirmacion(int, t_log*);
void enviar_query_master(void);
void recibir_lectura_de_master(int fd_master);

void* escuchar_mensajes_master(void*);
bool procesar_mensaje_master(void);
void terminar_programa(void);

#endif 