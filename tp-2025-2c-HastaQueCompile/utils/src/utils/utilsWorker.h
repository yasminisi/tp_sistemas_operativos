#ifndef UTILSWORKER_H_
#define UTILSWORKER_H_

#include<utils/utils.h>
#include <pthread.h>
#include <sys/time.h>
#include <stdint.h>

int fd_conexion_con_server_master = -1;
int fd_conexion_con_server_storage = -1;

t_log* logger_worker;
t_config* worker_config;
t_dictionary* queries;
t_dictionary* flushes;
t_dictionary* tablas_de_paginas;

/*  PARAMETROS */
char* ip_master;
char* puerto_master;
char* ip_storage;
char* puerto_storage;
int tam_memoria;
int retardo_memoria;
char* algoritmo_reemplazo;
char* path_queries;
char* log_level;

/* Looger */
t_log* logger_worker;
t_log* logger_obligatorio_worker;

/* Globales */
char* identificador;
char* path;
char* config_file;
int ciclo = 0;


// Un único bloque de memoria contigua.
void* espacio_memoria_principal;
size_t tam_pags; // Obtenido del handshake con Storage
int cantidad_marcos;

typedef struct utilsWorker
{
    char* path_query;
    int query_id;
    int pc;
} queries_specs;

queries_specs* query;

// ================== MEMORIA INTERNA ==================
// 1. Page Table Entry (PTE): La unidad de una tabla de páginas
typedef struct {
    bool presente;              // Si está en memoria o no
    bool bit_uso;               // Para CLOCK/CLOCK-M
    bool bit_modificado;        // Para CLOCK-M y para saber si hay que hacer flush
    uint64_t timestamp_lru;     // Para LRU: guardamos cuándo se usó por última vez
    char* file_tag;             // A qué File:Tag pertenece esta página
    int numero_pagina;          // El número de página (fisico) dentro del File:Tag
    int numero_marco;           // El marco físico donde está la página (-1 si no está presente)
    int posicion_en_tabla;        // Posición en la tabla de páginas del File:Tag
} t_pte;

// 2. Frame: La descripción de un marco en la memoria física
typedef struct {
    bool libre;
    int numero_pagina;  // El número de página (lógico) que ocupa este marco
} t_frame;

// 3. El Gestor de Memoria Principal: Una estructura que contiene todo
typedef struct {
    void* espacio_usuario;      // El gran bloque de memoria de malloc()
    t_frame* tabla_de_marcos;   // Un array con la info de cada marco
    t_pte* tabla_de_paginas;    // Un array con la info de cada pagina

    // Configuración
    int tam_memoria;
    int tam_pagina;
    int cantidad_marcos;
    int cantidad_paginas;
    char* algoritmo_reemplazo; // "LRU" o "CLOCK-M"
    int retardo_memoria;

    // Puntero para el algoritmo CLOCK
    int puntero_clock;

} t_memoria_manager;

// Variable global para nuestro gestor
t_memoria_manager* g_memoria;

// ================== ENUMERACIONES ==================
typedef enum{
    QUERY,
    LECTURA,
    DESALOJO,
    PC_QUERY,
    END_QUERY,
    ERROR_QUERY,
} op_code_master;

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
} cod_operacion_storage;
typedef enum{
    CREATEE,
    TRUNCATEE,
    WRITEE,
    FLUSHH,
    COMMITT,
    READD,
    TAGG,
    DELETEE,
    ENDD,
} instruction_code;

typedef enum {
    ST_ERR_FILE_TAG_INEXISTENTE = -10,
    ST_ERR_FILE_TAG_PREXISTENTE =-11,
    ST_ERR_SIN_ESPACIO = -12,
    ST_ERR_ESPACIO_INSUFICIENTE = -13,  
    ST_ERR_ESCRITURA_NO_PERMITIDA = -14,
    ST_ERR_FUERA_LIMITE = -15,
    STR_ERR_FALTA_ARGUMENTOS = -16
} storage_error;

int errorCode = 0;
bool hayError = false;

// ================== PARAMETROS ==================
void iniciar_parametros_globales(char* identificador);

// ================== COMUNICACIONES ==================
void iniciar_conexion_modulos();
void* canal_master(void* arg);   // devuelve void* si lo usás en pthread
void* canal_storage(void* arg);  // idem

// ================== ESTRUCTURA MEMORIA INTERNA ==================
void memoria_init();

// ================== QUERY INTERPRETER ==================
void query_interpreter();
void manipulacion_de_query(queries_specs* query);

// ================== INSTRUCCIONES ==================
void ejecutar_create(char* filetag);
void ejecutar_truncate(char* filetag, char* tamanio);
void memoria_escribir(char* file_tag, char* dlogica, char* dato);
void memoria_leer(char* file_tag, char* dlogica, char* tam);
void ejecutar_tag(char* filetag_origen, char* filetag_destino);
void ejecutar_commit(char* filetag);
void memoria_flush(char* file_tag);
void ejecutar_delete(char* filetag);

// ================== FUNCIONES DE MEMORIA INTERNA ==================
void* traducir_y_obtener_puntero(char* file_tag, int direccion_logica, int* numero_marco, int* offset_en_pagina);
int manejar_page_fault(char* file_tag, int numero_pagina);
int buscar_marco_libre();
int seleccionar_victima();

// ================== FUNCIONES INSTRUCCIONES ==================
char* concatenar_numeros(int numero1, int numero2);
void guardar_flush(char* filetag);

// ================== ENVIOS Y RECEPCIONES ==================
void enviarPaqueteStorage(int instruccion, void* valores1, void* valores2, void* valores3);
void enviarPaqueteMaster(int instruccion, void* valores1, void* valores2, void* valores3);
void* recibirPaqueteMaster(int unSocket);
void* recibirPaqueteStorage(int unSocket);
int recibir_ErrorCode(cod_operacion_storage instruccion, void* parametro1, void* parametro2);

// ================ HANDSHAKE ==================
bool realizar_handshake_master();
bool realizar_handshake_storage();

// ================== DESALOJO ==================
void chequeoDesalojo(char* filetag);

/* ======= Helpers para protocolo READ con Storage ============ */
bool recibir_paquete_storage_simple(int sock, t_paquete** out_paquete);
bool parse_read_packet(const t_paquete* paquete, int* out_status, void** data, int* data_size);
bool solicitar_read_pagina(const char* file_tag, int numero_pagina, void** out_data, int* out_size);

// ================== EXTRAS ==================
long int obtener_timestamp_actual();
instruction_code getInstructionCode(char* instr);
char* tipoDeError(int codigo);
void liberar_recursos_worker(void);

#endif