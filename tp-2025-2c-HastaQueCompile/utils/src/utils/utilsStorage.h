#ifndef UTILSSTORAGE_H_
#define UTILSSTORAGE_H_

#include<utils/utils.h>
#include<commons/log.h>
#include<commons/config.h>
#include<commons/string.h>
#include<commons/collections/dictionary.h>
#include<commons/collections/list.h>
#include <pthread.h>
#include <commons/bitarray.h>
#include <fcntl.h>
#include <unistd.h>
#include <math.h>
#include <stdbool.h>
#include <sys/stat.h>
#include <sys/mman.h>

typedef struct 
{
    int PUERTO_ESCUCHA;
    bool FRESH_START; //debe ser bool
    char* PUNTO_MONTAJE;
    int RETARDO_OPERACION;
    int RETARDO_ACCESO_BLOQUE;
    char* LOG_LEVEL;
}config_storage;

typedef struct 
{   int FS_SIZE;
    int BLOCK_SIZE;
}config_superblock;

typedef enum {
    CREATE,
    TRUNCATE,
    WRITE,
    FLUSH,
    COMMIT,
    READ,
    TAG,
    DELETE,
    END,
    TAM_BLOQUE,
} cod_operacion_worker;

typedef struct {
    cod_operacion_worker codigo_operacion;
    t_buffer* buffer;
} t_paquete_worker;

typedef struct {
    char* path_directorio;    
    int cantidad_bloques;     
    t_list* bloques;          
} directorio_physical_blocks;

typedef enum {
    ST_ERR_FILE_TAG_INEXISTENTE = -10,
    ST_ERR_FILE_TAG_PREXISTENTE =-11,
    ST_ERR_SIN_ESPACIO = -12,
    ST_ERR_ESPACIO_INSUFICIENTE = -13,  
    ST_ERR_ESCRITURA_NO_PERMITIDA = -14,
    ST_ERR_FUERA_LIMITE = -15,
    STR_ERR_FALTA_ARGUMENTOS = -16
} storage_error;

extern t_bitarray* bitmap;
extern int bitmap_archivo;
extern size_t tamaño_bitmap;

extern config_superblock config_data_superblock;
extern config_storage config_data_storage;
extern t_log* logger_storage;
extern t_config* config_blocks_hash_index;
extern char* path_blocks_hash_index;
extern int cantidad_workers_conectados;
extern pthread_mutex_t workers_count_mtx;

extern pthread_mutex_t files_mtx; // protege operaciones sobre el directorio files y metadata

// Operaciones de alto nivel a exponer a storage.c

config_storage inicializarConfiguracionStorage(char*);
char* generar_path(const char*, const char*);
config_superblock inicializarConfiguracionSuperblock(void);
void inicializar_estructuras_storage();
t_paquete_worker* recibir_paquete_worker(int);
void inicializar_bitmap();
void destruir_bitmap();
void ocupar_bloque(int);
void liberar_bloque(int);
int buscar_bloque_libre(); 
void inicializar_dir_physical_block();
int inicializar_initial_file(void);
int escribir_metadata_tag(const char*, int, const int*, int , const char* );
int crear_hardlink_bloque_logico(int , const char* , int );
void inicializar_dir_files(void);
int escribir_char_en_bloque_fisico(int , char );
char* path_block_fisico(int );
void inicializar_blocks_hash_index();
int obtener_bloque_por_contenido(const char* contenido, size_t size);
int buscar_bloque_por_hash(const char* hash);
void registrar_bloque_hash(const char* hash, int nro_bloque);
void borrar_contenido_directorio(const char* path_base);

void test_obtener_bloque();

// Retardo en ms
void retardo(int retardo_time);

// Deserializadores
int deserializar_create(t_paquete_worker* paquete, int* qid, char** out_name, char** out_tag);
int deserializar_commit(t_paquete_worker* paquete, int* qid, char** out_name, char** out_tag);
int deserializar_flush(t_paquete_worker* paquete, int* qid, char** out_name, char** out_tag);
int deserializar_tag(t_paquete_worker* paquete, int* qid, char** out_name_origen, char** out_origen, char** out_name_destino, char** out_destino);
int deserializar_delete(t_paquete_worker* paquete, int* qid, char** out_name, char** out_tag);
int deserializar_truncate(t_paquete_worker* paquete, int* qid, char** out_name, char** out_tag, int* out_new_size);
int deserializar_write(t_paquete_worker* paquete, int* qid, char** out_name, char** out_tag, int* out_nro_bloque, void** out_data, int* out_size);
int deserializar_read(t_paquete_worker* paquete, int* qid, char** out_name, char** out_tag, int* out_nro_bloque);

// Envío de respuestas
int enviar_respuesta_int_worker(int cliente, int value, t_log* logger);
int enviar_respuesta_data_worker(int cliente, const void* data, int size, t_log* logger);
int enviar_read_status_packet(int cliente, int status, t_log* logger);

int storage_create_file(int query_id, const char* file_name, const char* tag_name);
int storage_truncate_file(int query_id, const char* file_name, const char* tag_name, int new_size_bytes);
int storage_tag_file(int query_id, const char* file_name, const char* tag_origen, const char* tag_destino);
int storage_commit_tag(int query_id, const char* file_name, const char* tag_name);
int storage_flush_tag(int query_id, const char* file_name, const char* tag_name);
int storage_write_block(int query_id, const char* file_name, const char* tag_name, int nro_logico, const void* buffer, int buffer_size);
int storage_read_block(int query_id, const char* file_name, const char* tag_name, int nro_logico, void** out_buffer, int* out_size);
int storage_delete_tag(int query_id, const char* file_name, const char* tag_name);
int storage_flush_all(void);
int storage_end(void);

int obtener_bloque_fisico_de_logico(const char* path_logico);
int eliminar_bloque_hash(int nro_bloque);

#endif 