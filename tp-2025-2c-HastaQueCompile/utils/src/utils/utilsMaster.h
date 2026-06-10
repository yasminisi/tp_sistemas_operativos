#ifndef UTILSMASTER_H_
#define UTILSMASTER_H_

#include <utils/utils.h>
#include <commons/log.h>
#include <commons/config.h>
#include <commons/string.h>
#include <commons/collections/dictionary.h>
#include <commons/collections/list.h>
#include <pthread.h>
#include <semaphore.h>

extern t_config* config_master;
extern t_log* logger_master;

extern char* puerto_escucha;
extern char* algoritmo_planificacion;
extern int tiempo_aging;
extern char* master_log_level;

extern int fd_escucha;
extern int contador_QID;
extern pthread_mutex_t mutex_QID;

// Sobre planificacion

extern t_list* cola_ready;
extern t_list* cola_exec;
extern t_list* cola_exit;

extern pthread_mutex_t mutex_cola_ready;
extern pthread_mutex_t mutex_cola_exec;
extern pthread_mutex_t mutex_cola_exit;
extern pthread_mutex_t mutex_finalizacion;


extern sem_t hay_query_en_READY;
extern sem_t fin_desalojo;

extern pthread_t planificador;

// Sobre identificacion de Workers

extern t_list* workers;                 // lista global de workers
extern pthread_mutex_t mutex_workers;   // mutex para la lista
extern sem_t hay_worker_libre;          // cuántos workers están libres

typedef struct {
    int WID;        // ID del Worker
    int socket;     // conexión
    bool libre;     // disponible o no
    int QID_actual; // QID de la query en ejecucion
} t_worker;

typedef enum{
    READY,
    EXEC,
    EXIT
} t_estado_query;

typedef enum{
    DESCONEXION,
    PRIORIDAD
} t_motivo_desalojo;

typedef struct{
    int QID;
    char* path;
    int prioridad;
    t_estado_query estado;
    int WID_asignado;
    int program_counter; // PARA DESALOJO Y REPLANIFICACION
    int fd_conexion;
} t_query;

// Inicialización
void extraer_parametros_master(void);
void mostrar_parametros_master(void);
void inicializar_planificador(void);
void inicializar_colas_planificador(void);
void inicializar_mutexes_planificador(void);
void inicializar_semaforos_planificador(void);

// Finalización
void finalizar_planificador(void);
void liberar_colas_planificador(void);
void liberar_mutexes_planificador(void);
void liberar_semaforos_planificador(void);

// Atender solicitudes
int lanzar_manejador_solicitudes(void);
void* atender_solicitudes(void*);
t_codigo_HS recibir_cod_cliente(int);
int enviar_confirmacion(int, t_log*);

// Atender QCs
int lanzar_atendedor_QC(int);
void* atender_QC(void*);
t_query* recibir_query_QC(int);
void esperar_desconexion(t_query*, int);
bool enviar_lectura_a_QC(int fd_qc, char* filetag, int filetag_length, char* contenido, int contenido_length);
void enviar_paquete_QC(t_codigo_QC_master codigo, void* data, int data_size, int fd_qc);

// Atender Workers
int lanzar_atendedor_worker(int);
void* atender_worker(void*);
void esperar_mensajes_worker(t_worker*, int);
void* recibir_paquete_worker(int fd_conexion);

// Manejo de Queries
t_query* crear_query(char*, int, int);
void destruir_query(void*);
void imprimir_query(t_query*, t_log*);
char* estado_query_a_string(t_estado_query);
void mostrar_queries_activas(void);
void mostrar_queries_en_EXIT(void);
void mostrar_query(void*);
void encolar_en(t_estado_query, t_query*);
void desencolar_de_donde_este(t_query*);
t_query* buscar_query_por_QID(int);
void asignar_query(t_query*, t_worker*);
void desasignar_query(t_query*, t_worker*);
void finalizar_query(t_query*, t_codigo_QC_master);
char* codigo_fin_query_a_string(t_codigo_QC_master);

// Manejo de Workers
t_worker* crear_worker(int WID, int fd_conexion);
void cargar_worker(t_worker*);
int nivel_MP(void);
void mostrar_workers(void);
void mostrar_worker(void*);
t_worker* seleccionar_worker_libre(void);
void destruir_worker(t_worker*);
void quitar_worker(t_worker*);

// Planificar
int iniciar_planificador(char*);
void* planificar_por_FIFO(void*);
t_query* verificar_queries(void);
t_worker* verificar_workers(void);
t_worker* buscar_worker_por_WID(int);
void enviar_query_worker(t_query*, t_worker*);
int desalojar_query(t_query*, t_worker*, t_motivo_desalojo);
char* motivo_desalojo_a_string(t_motivo_desalojo);
void* planificar_por_prioridades(void*);
void* aging_individual(void*);
void iniciar_aging_para_query(t_query*);

#endif