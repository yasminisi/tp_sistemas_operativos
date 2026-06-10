#include "utilsStorage.h"
#include <commons/crypto.h>
#include <dirent.h>
#include <sys/stat.h>
#include <unistd.h>
#include <commons/string.h>

#ifndef PATH_MAX      // Fallback por si no está definido
#define PATH_MAX 4096
#endif


t_bitarray* bitmap = NULL;
int bitmap_archivo = -1;
size_t tamaño_bitmap = 0;
void* bitmap_map = NULL;
t_config* config_blocks_hash_index = NULL;
char* path_blocks_hash_index = NULL;

int cantidad_workers_conectados = 0;
pthread_mutex_t workers_count_mtx = PTHREAD_MUTEX_INITIALIZER;

//Realizo la lectura del config de storage
config_storage inicializarConfiguracionStorage(char* config){

    t_config* storage_config = config_create(config);

    //inicializo las variables de config
    config_data_storage.PUERTO_ESCUCHA = config_get_int_value(storage_config, "PUERTO_ESCUCHA");
    char* fresh = config_get_string_value(storage_config, "FRESH_START");
    config_data_storage.FRESH_START = (strcmp(fresh, "TRUE")==0);
    const char* pm = config_get_string_value(storage_config, "PUNTO_MONTAJE");
    config_data_storage.PUNTO_MONTAJE = strdup(pm);  
    config_data_storage.RETARDO_OPERACION = config_get_int_value(storage_config, "RETARDO_OPERACION");
    config_data_storage.RETARDO_ACCESO_BLOQUE = config_get_int_value(storage_config, "RETARDO_ACCESO_BLOQUE");
    config_data_storage.LOG_LEVEL = strdup(config_get_string_value(storage_config, "LOG_LEVEL"));
    
    config_destroy(storage_config);
    
    return config_data_storage;
};


// helper
char* generar_path(const char* base, const char* name) {
    size_t len = strlen(base) + 1 + strlen(name) + 1;
    char* p = malloc(len);
    if (!p) return NULL;
    snprintf(p, len, "%s/%s", base, name);
    return p;
}

// ------- superblock -------
config_superblock inicializarConfiguracionSuperBlock(void) {
    char* ruta = generar_path(config_data_storage.PUNTO_MONTAJE, "superblock.config");

    t_config* superblock_config = config_create(ruta);
    free(ruta);

    config_data_superblock.FS_SIZE    = config_get_int_value(superblock_config, "FS_SIZE");
    config_data_superblock.BLOCK_SIZE = config_get_int_value(superblock_config, "BLOCK_SIZE");

    config_destroy(superblock_config);
    return config_data_superblock;
}
void inicializar_estructuras_storage(){
    config_data_superblock = inicializarConfiguracionSuperBlock();
    log_info(logger_storage, "Super block leido");

    // Generar path al archivo blocks_hash_index.config
    path_blocks_hash_index = generar_path(config_data_storage.PUNTO_MONTAJE, "blocks_hash_index.config");

    if(config_data_storage.FRESH_START){
        borrar_contenido_directorio(config_data_storage.PUNTO_MONTAJE);
        log_debug(logger_storage, "INICIALIZANDO FILESYSTEM.");
        inicializar_bitmap();
        inicializar_blocks_hash_index();
        inicializar_dir_physical_block();
        inicializar_dir_files();
        inicializar_initial_file();
    }
    else{
        log_debug(logger_storage, "LEVANTANDO FILESYSTEM EXISTENTE.");
        // FUNDAMENTAL: Cargar el bitmap y el índice en memoria
        inicializar_bitmap();
        inicializar_blocks_hash_index();
    }
}

void borrar_contenido_directorio(const char* path_base) {
    DIR* dir = opendir(path_base);
    if (!dir) {
        log_warning(logger_storage, "No se pudo abrir el directorio %s para borrar su contenido", path_base);
        return;
    }

    struct dirent* entry;   // cada entry tiene el campo d_name con el nombre del archivo/subdirectorio

    // recorro todas las entradas del directorio
    while ((entry = readdir(dir)) != NULL) { // readdir devuelve una entrada a la vez del contenido del directorio
        if (strcmp(entry->d_name, ".") == 0 || strcmp(entry->d_name, "..") == 0)    // ignoro entradas del directorio actual y padre
            continue;

        if (strcmp(entry->d_name, "superblock.config") == 0)    // ignoro superblock
            continue;
            
        char* path_completo = generar_path(path_base, entry->d_name);

        // para ver si es directorio o archivo
        struct stat st;
        if (stat(path_completo, &st) == -1) {
            log_error(logger_storage, "No se pudo obtener info de %s", path_completo);
            free(path_completo);
            continue;
        }

        // si es directorio lo borramos recursivamente
            if (S_ISDIR(st.st_mode)) {
                borrar_contenido_directorio(path_completo); // elimino subdirectorios con rmdir
                if (rmdir(path_completo) == 0)
                    log_debug(logger_storage, "Directorio eliminado: %s", path_completo);
                else
                    log_warning(logger_storage, "No se pudo eliminar el directorio: %s", path_completo);
            } else {
                if (remove(path_completo) == 0) // si es archivo elimino con remove
                    log_debug(logger_storage, " Archivo eliminado: %s", path_completo);
                else
                    log_warning(logger_storage, " No se pudo eliminar el archivo: %s", path_completo);
            }
            free(path_completo);
        }
    closedir(dir);
}



// ------- bitmap --------
void inicializar_bitmap(void) {
    int bloques = config_data_superblock.FS_SIZE / config_data_superblock.BLOCK_SIZE;
    tamaño_bitmap = (size_t)ceil((double)bloques / 8.0);

    char* path_bitmap = generar_path(config_data_storage.PUNTO_MONTAJE, "bitmap.bin");

    bitmap_archivo = open(path_bitmap, O_RDWR | O_CREAT, 0644);
    free(path_bitmap);
    
    if (bitmap_archivo == -1) {
        log_error(logger_storage, "No se pudo abrir/crear bitmap.bin");
        return;
    }

    if (ftruncate(bitmap_archivo, (off_t)tamaño_bitmap) == -1) {
        log_error(logger_storage, "ftruncate(bitmap) falló");
        close(bitmap_archivo);
        bitmap_archivo = -1;
        return;
    }

    bitmap_map = mmap(NULL, tamaño_bitmap, PROT_READ | PROT_WRITE, MAP_SHARED, bitmap_archivo, 0);
    if (bitmap_map == MAP_FAILED) {
        log_error(logger_storage, "mmap(bitmap) falló");
        close(bitmap_archivo);
        bitmap_archivo = -1;
        bitmap_map = NULL;
        return;
    }

    bitmap = bitarray_create_with_mode(bitmap_map, tamaño_bitmap, LSB_FIRST);
    if (!bitmap) {
        log_error(logger_storage, "bitarray_create_with_mode falló");
        munmap(bitmap_map, tamaño_bitmap);
        close(bitmap_archivo);
        bitmap_map = NULL;
        bitmap_archivo = -1;
        return;
    }

    if (config_data_storage.FRESH_START) {
        memset(bitmap_map, 0, tamaño_bitmap);
        bitarray_set_bit(bitmap, 0);
        msync(bitmap_map, tamaño_bitmap, MS_SYNC);
        log_info(logger_storage, "Bitmap CREADO y limpiado (bloque 0 reservado).");
    } else {
        if (!bitarray_test_bit(bitmap, 0)) {
            bitarray_set_bit(bitmap, 0);
            msync(bitmap_map, tamaño_bitmap, MS_SYNC);
            log_warning(logger_storage, "Bitmap: Bloque 0 forzado a ocupado.");
        }
        log_info(logger_storage, "Bitmap LEIDO de disco.");
    }
}

void destruir_bitmap(void) {
    if (bitmap) { bitarray_destroy(bitmap); bitmap = NULL; }
    if (bitmap_map) {
        msync(bitmap_map, tamaño_bitmap, MS_SYNC);
        munmap(bitmap_map, tamaño_bitmap);
        bitmap_map = NULL;
    }
    if (bitmap_archivo != -1) { close(bitmap_archivo); bitmap_archivo = -1; }
    log_info(logger_storage, "Bitmap destruido correctamente");
}

void ocupar_bloque(int nro_bloque) {
    if (!bitmap) return;
    int bloques = (int)(tamaño_bitmap * 8);
    if (nro_bloque < 0 || nro_bloque >= bloques) {
        log_error(logger_storage, "Bloque %d fuera de rango (0..%d)", nro_bloque, bloques - 1);
        return;
    }
    bitarray_set_bit(bitmap, nro_bloque);
    msync(bitmap_map, tamaño_bitmap, MS_SYNC);
}

void liberar_bloque(int nro_bloque) {
    if (!bitmap) return;
    int bloques = (int)(tamaño_bitmap * 8);
    if (nro_bloque < 0 || nro_bloque >= bloques) {
        log_error(logger_storage, "Bloque %d fuera de rango (0..%d)", nro_bloque, bloques - 1);
        return;
    }
    bitarray_clean_bit(bitmap, nro_bloque);
    msync(bitmap_map, tamaño_bitmap, MS_SYNC);
}

// util: primer bloque libre
int buscar_bloque_libre(void) {
    if (!bitmap) return -1;
    int bloques = (int)(tamaño_bitmap * 8);
    for (int i = 0; i < bloques; i++) {
        if (!bitarray_test_bit(bitmap, i)) return i;
    }
    return -1; // sin espacio
}
t_paquete_worker* recibir_paquete_worker(int cliente_worker){
    t_paquete_worker* paquete = malloc(sizeof(t_paquete_worker));
    paquete->buffer = malloc(sizeof(t_buffer));

    if (recv(cliente_worker, &(paquete->codigo_operacion), sizeof(int), MSG_WAITALL) <= 0) {
        log_warning(logger_storage, "Error al recibir código de operación");
        free(paquete->buffer);
        free(paquete);
        return NULL;
    }

    if (recv(cliente_worker, &(paquete->buffer->size), sizeof(int), MSG_WAITALL) <= 0) {
        log_warning(logger_storage, "Error al recibir tamaño del buffer");
        free(paquete->buffer);
        free(paquete);
        return NULL;
    }

    paquete->buffer->stream = malloc(paquete->buffer->size);
    if (recv(cliente_worker, paquete->buffer->stream, paquete->buffer->size, MSG_WAITALL) <= 0) {
        log_warning(logger_storage, "Error al recibir stream del buffer");
        free(paquete->buffer->stream);
        free(paquete->buffer);
        free(paquete);
        return NULL;
    }
    return paquete;
}


// Mutex para operaciones sobre files/metadata
pthread_mutex_t files_mtx = PTHREAD_MUTEX_INITIALIZER;

// Crea el directorio files/<file>/<tag>/logical_blocks y escribe metadata en WORK_IN_PROGRESS
int storage_create_file(int query_id, const char* file_name, const char* tag_name) {
    if (!file_name || !tag_name) return STR_ERR_FALTA_ARGUMENTOS;

    pthread_mutex_lock(&files_mtx);

    char* path_files = generar_path(config_data_storage.PUNTO_MONTAJE, "files");
    char* path_file  = generar_path(path_files, file_name);
    
    // 1. Verificamos/Creamos la carpeta del FILE
    struct stat st;
    if (stat(path_file, &st) != 0) {
        // No existe, la creamos
        if (mkdir(path_file, 0777) != 0) {
            free(path_files); free(path_file);
            pthread_mutex_unlock(&files_mtx);
            return -1; // Error interno creando carpeta
        }
    }

    // 2. Verificamos si existe el TAG específico
    char* path_tag = generar_path(path_file, tag_name);
    if (stat(path_tag, &st) == 0) {
        // Ya existe el tag -> Error
        free(path_files); free(path_file); free(path_tag);
        pthread_mutex_unlock(&files_mtx);
        return ST_ERR_FILE_TAG_PREXISTENTE; 
    }

    // 3. Creamos la estructura del TAG
    mkdir(path_tag, 0777);

    // logical_blocks
    char* path_logical = generar_path(path_tag, "logical_blocks");
    mkdir(path_logical, 0777);

    // metadata inicial: TAMAÑO=0, BLOCKS=[], ESTADO=WORK_IN_PROGRESS
    escribir_metadata_tag(path_tag, 0, NULL, 0, "WORK_IN_PROGRESS");

    free(path_files);
    free(path_file);
    free(path_tag);
    free(path_logical);
    pthread_mutex_unlock(&files_mtx);

    log_info(logger_storage, "## %d - File Creado %s:%s", query_id, file_name, tag_name);
    return 1;
}

// Ajusta el tamaño del tag: agrega o quita archivos lógicos. Asume bloque 0 existente.
int storage_truncate_file(int query_id, const char* file_name, const char* tag_name, int new_size_bytes) {
    if (!file_name || !tag_name) return STR_ERR_FALTA_ARGUMENTOS;

    int blk = config_data_superblock.BLOCK_SIZE;

    log_info(logger_storage, "TRUNCATE: tamanio %d", new_size_bytes);


    // Debe ser >= 0 y múltiplo de BLOCK_SIZE
    if (new_size_bytes < 0 || (new_size_bytes % blk) != 0) {
        log_warning(logger_storage, "TRUNCATE: tamaño inválido (no múltiplo de BLOCK_SIZE)");
        return ST_ERR_FUERA_LIMITE;
    }

    pthread_mutex_lock(&files_mtx);

    char* path_files   = generar_path(config_data_storage.PUNTO_MONTAJE, "files");
    char* path_file    = generar_path(path_files, file_name);
    char* path_tag     = generar_path(path_file, tag_name);
    char* path_meta    = generar_path(path_tag, "metadata.config");
    char* path_logical = NULL;

    struct stat st;

    // validar existencia del file
    if (stat(path_file, &st) != 0) {
        free(path_files); free(path_file); free(path_tag); free(path_meta);
        pthread_mutex_unlock(&files_mtx);
        return ST_ERR_FILE_TAG_INEXISTENTE;
    }

    // validar existencia del tag
    if (stat(path_tag, &st) != 0) {
        free(path_files); free(path_file); free(path_tag); free(path_meta);
        pthread_mutex_unlock(&files_mtx);
        return ST_ERR_FILE_TAG_INEXISTENTE;
    }

    // validar existencia de metadata
    FILE* f = fopen(path_meta, "r");
    if (!f) {
        free(path_files); free(path_file); free(path_tag); free(path_meta);
        pthread_mutex_unlock(&files_mtx);
        return ST_ERR_FILE_TAG_INEXISTENTE; // o error interno, según tu enum
    }

    int  current_size = 0;
    char estado[64]   = {0};
    char line[512];

    // Leer TAMAÑO y ESTADO desde metadata
    while (fgets(line, sizeof(line), f)) {
        if (!strncmp(line, "TAMAÑO=", 7)) {
            current_size = atoi(line + 7);
        } else if (!strncmp(line, "ESTADO=", 7)) {
            strncpy(estado, line + 7, sizeof(estado) - 1);
        }
    }
    fclose(f);

    // limpiar \n / \r de ESTADO
    for (char* p = estado; *p; ++p) {
        if (*p == '\n' || *p == '\r') *p = '\0';
    }

    // No se puede truncar si está COMMITED
    if (!strcmp(estado, "COMMITED")) {
        free(path_files); free(path_file); free(path_tag); free(path_meta);
        pthread_mutex_unlock(&files_mtx);
        return ST_ERR_ESCRITURA_NO_PERMITIDA;
    }

    // Cantidad de bloques actual y nueva (como pedía el enunciado, múltiplos del bloque)
    int curr_blocks = (current_size == 0) ? 0 : current_size / blk;
    int new_blocks  = (new_size_bytes == 0) ? 0 : new_size_bytes / blk;

    path_logical = generar_path(path_tag, "logical_blocks");

    // Expandir: crear hardlinks a bloque físico 0
    if (new_blocks > curr_blocks) {
        for (int i = curr_blocks; i < new_blocks; i++) {
            char name_log[16];
            snprintf(name_log, sizeof(name_log), "%06d.dat", i);
            char* p_log = generar_path(path_logical, name_log);

            // Evita recrear si existe
            struct stat stl;
            if (stat(p_log, &stl) != 0) {
                if (crear_hardlink_bloque_logico(0, path_logical, i) == -1) {
                    free(p_log);
                    free(path_files); free(path_file); free(path_tag); free(path_meta); free(path_logical);
                    pthread_mutex_unlock(&files_mtx);
                    return ST_ERR_SIN_ESPACIO; 
                }
                log_info(logger_storage, "## %d - Hard Link Agregado %s:%s Se agregó el hard link del bloque lógico %d al bloque físico 0", query_id, file_name, tag_name, i);
                retardo(config_data_storage.RETARDO_ACCESO_BLOQUE);
            }
            free(p_log);
        }
    }
    // Achicar: unlink y liberar bitmap/hash si el bloque físico queda sin referencias
    else if (new_blocks < curr_blocks) {
        for (int i = curr_blocks - 1; i >= new_blocks; i--) {
            char name_log[16];
            snprintf(name_log, sizeof(name_log), "%06d.dat", i);
            char* p_log = generar_path(path_logical, name_log);

            int bloque = obtener_bloque_fisico_de_logico(p_log);

            if (unlink(p_log) == 0) {
                log_info(logger_storage, "## %d - Hard Link Eliminado %s:%s Se eliminó el hard link del bloque lógico %d al bloque físico %d", query_id, file_name, tag_name, i, bloque);
                retardo(config_data_storage.RETARDO_ACCESO_BLOQUE);

                if (bloque >= 0 && bloque != 0) {
                    char* pf = path_block_fisico(bloque);
                    if (pf) {
                        struct stat stf;
                        // Si el bloque físico ya no tiene más hard links → liberar
                        if (stat(pf, &stf) == 0 && stf.st_nlink <= 1) {
                            liberar_bloque(bloque);
                            eliminar_bloque_hash(bloque);
                            log_info(logger_storage, "## %d - Bloque Físico Liberado %d", query_id, bloque);
                        }
                        free(pf);
                    }
                }
            } else {
                log_warning(logger_storage, "TRUNCATE: no se pudo unlink %s", p_log);
            }
            free(p_log);
        }
    }


    int* bloques_arr = NULL;

    if (new_blocks > 0) {
        bloques_arr = (int*) malloc(sizeof(int) * new_blocks);
        if (!bloques_arr) {
            free(path_files); free(path_file); free(path_tag); free(path_meta); free(path_logical);
            pthread_mutex_unlock(&files_mtx);
            return ST_ERR_FUERA_LIMITE; // o error interno por malloc
        }

        for (int i = 0; i < new_blocks; i++) {
            char name_log[16];
            snprintf(name_log, sizeof(name_log), "%06d.dat", i);
            char* p = generar_path(path_logical, name_log);

            int b = obtener_bloque_fisico_de_logico(p);
            if (b < 0) b = 0; // fallback a bloque 0 si algo falla

            bloques_arr[i] = b;
            free(p);
        }
    }

    // TAMAÑO en metadata debe ser el new_size_bytes pedido
    int tamanio_bytes = new_size_bytes;

    if (escribir_metadata_tag(path_tag, tamanio_bytes, bloques_arr, new_blocks, "WORK_IN_PROGRESS") == -1) {
        if (bloques_arr) free(bloques_arr);
        free(path_files); free(path_file); free(path_tag); free(path_meta); free(path_logical);
        pthread_mutex_unlock(&files_mtx);
        return ST_ERR_FUERA_LIMITE;
    }

    if (bloques_arr) free(bloques_arr);
    free(path_files); free(path_file); free(path_tag); free(path_meta); free(path_logical);

    pthread_mutex_unlock(&files_mtx);

    log_info(logger_storage, "## %d - File Truncado %s:%s Tamaño: %d", query_id, file_name, tag_name, new_size_bytes);
    return 1; // OK
}



int storage_tag_file(int query_id, const char* file_name, const char* tag_origen, const char* tag_destino) {
    if (!file_name || !tag_origen || !tag_destino) return STR_ERR_FALTA_ARGUMENTOS;

    pthread_mutex_lock(&files_mtx);

    char* path_files = generar_path(config_data_storage.PUNTO_MONTAJE, "files");
    char* path_base  = generar_path(path_files, file_name);
    char* path_src   = generar_path(path_base, tag_origen);
    char* path_dst   = generar_path(path_base, tag_destino);

    struct stat st;

    if (stat(path_dst, &st) == 0) {
        // Si stat retorna 0, el archivo/directorio ya existe
        free(path_files); free(path_base); free(path_src); free(path_dst);
        pthread_mutex_unlock(&files_mtx);
        return ST_ERR_FILE_TAG_PREXISTENTE; 
    }

    // validar existencia del file
    if (stat(path_base, &st) != 0) {
        free(path_files); free(path_base); free(path_src); free(path_dst);
        pthread_mutex_unlock(&files_mtx);
        return ST_ERR_FILE_TAG_INEXISTENTE;
    }

    // validar existencia del tag origen
    if (stat(path_src, &st) != 0) { 
        free(path_files); free(path_base); free(path_src); free(path_dst);
        pthread_mutex_unlock(&files_mtx);
        return ST_ERR_FILE_TAG_INEXISTENTE;
    }

    if (stat(path_dst, &st) != 0) {        
        // no existe → crearlo
        if (mkdir(path_dst, 0777) != 0) {
            log_error(logger_storage, "No se pudo crear %s", path_dst);
            free(path_files); free(path_base); free(path_src); free(path_dst);
            pthread_mutex_unlock(&files_mtx);
            return ST_ERR_FILE_TAG_INEXISTENTE;
        }
    }

    char* src_log = generar_path(path_src, "logical_blocks");
    char* dst_log = generar_path(path_dst, "logical_blocks");

    mkdir(dst_log, 0777);

    DIR* d = opendir(src_log);
    if (d) {
        struct dirent* ent;
        while ((ent = readdir(d)) != NULL) {
            if (!strcmp(ent->d_name,".") || !strcmp(ent->d_name,"..")) continue;
            char* psrc = generar_path(src_log, ent->d_name);
            char* pdst = generar_path(dst_log, ent->d_name);

            if (link(psrc, pdst) == -1) {
                log_warning(logger_storage, "TAG: falló link %s -> %s", psrc, pdst);
            }

            free(psrc); 
            free(pdst);

            retardo(config_data_storage.RETARDO_ACCESO_BLOQUE);
        }
        closedir(d);
    }

    // Copiar metadata
    char* meta_src = generar_path(path_src, "metadata.config");
    char* meta_dst = generar_path(path_dst, "metadata.config");
    FILE* fs = fopen(meta_src, "r");

    if (fs) {
        int tamanio = 0; 
        char blocks_line[2048] = "[]";
        char line[1024];

        while (fgets(line, sizeof(line), fs)) {
            if (!strncmp(line,"TAMAÑO=",7))           tamanio = atoi(line+7);
            else if (!strncmp(line,"BLOCKS=",7))      strncpy(blocks_line, line+7, sizeof(blocks_line)-1);
        }
        fclose(fs);

        FILE* fdw = fopen(meta_dst, "w");
        if (fdw) {
            fprintf(fdw, "TAMAÑO=%d\n", tamanio);
            fprintf(fdw, "BLOCKS=%s", blocks_line);
            if (blocks_line[strlen(blocks_line)-1] != '\n') fputc('\n', fdw);
            fprintf(fdw, "ESTADO=WORK_IN_PROGRESS\n");
            fclose(fdw);
        }
    }

    free(path_files); free(path_base); free(path_src); free(path_dst);
    free(src_log);    free(dst_log);  free(meta_src); free(meta_dst);

    pthread_mutex_unlock(&files_mtx);

    log_info(logger_storage, "## %d - Tag creado %s:%s", query_id, file_name, tag_destino);

    return 1;
}


void inicializar_dir_physical_block() {
    char* path = generar_path(config_data_storage.PUNTO_MONTAJE, "physical_blocks");
    mkdir(path, 0777);

    int cantidad_bloques = config_data_superblock.FS_SIZE / config_data_superblock.BLOCK_SIZE;

    for (int i = 0; i < cantidad_bloques; i++) {
        char nombre_bloque[50];
        sprintf(nombre_bloque, "%s/block%04d.dat", path, i);

        int fd = open(nombre_bloque, O_RDWR | O_CREAT, S_IRUSR | S_IWUSR);
        ftruncate(fd, config_data_superblock.BLOCK_SIZE);

        // Inicializar en 0
        void* bloque_map = mmap(NULL, config_data_superblock.BLOCK_SIZE, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
        memset(bloque_map, '0', config_data_superblock.BLOCK_SIZE);
        msync(bloque_map, config_data_superblock.BLOCK_SIZE, MS_SYNC);
        munmap(bloque_map, config_data_superblock.BLOCK_SIZE);
        close(fd);
    }

    free(path);
}

// Devuelve path al archivo físico de bloque "block%04d.dat" (caller libera).
char* path_block_fisico(int nro_bloque) {
    char* base = generar_path(config_data_storage.PUNTO_MONTAJE, "physical_blocks");
    if (!base) return NULL;
    size_t len = strlen(base) + 1 + strlen("block0000.dat") + 1;
    char* path = malloc(len);
    if (!path) { free(base); return NULL; }
    snprintf(path, len, "%s/block%04d.dat", base, nro_bloque);
    free(base);
    return path;
}

int escribir_char_en_bloque_fisico(int nro_bloque, char ch) {
    char* path_fis = path_block_fisico(nro_bloque);
    if (!path_fis) return -1;
    int fd = open(path_fis, O_RDWR);
    if (fd == -1) { perror("open fisico"); free(path_fis); return -1; }

    void* map = mmap(NULL, config_data_superblock.BLOCK_SIZE, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (map == MAP_FAILED) { perror("mmap fisico"); close(fd); free(path_fis); return -1; }

    memset(map, (unsigned char)ch, config_data_superblock.BLOCK_SIZE);
    msync(map, config_data_superblock.BLOCK_SIZE, MS_SYNC);
    munmap(map, config_data_superblock.BLOCK_SIZE);
    close(fd);
    free(path_fis);
    return 0;
}

void inicializar_dir_files(void) {
    char* path_files = generar_path(config_data_storage.PUNTO_MONTAJE, "files");
    mkdir(path_files, 0777);
    free(path_files);

}

// Crea logical_blocks/<num_logico>.dat como hard link al bloque físico "bloque_fisico".
int crear_hardlink_bloque_logico(int bloque_fisico, const char* path_logical_blocks, int num_logico) {
    // path físico
    char* path_fis = path_block_fisico(bloque_fisico);
    if (!path_fis) return -1;

    // path lógico (usar generar_path para evitar truncation)
    char name_log[16];
    snprintf(name_log, sizeof(name_log), "%06d.dat", num_logico);
    char* path_log = generar_path(path_logical_blocks, name_log);

    // crear link duro
    if (link(path_fis, path_log) == -1) {
        perror("link hard");
        free(path_fis);
        free(path_log);
        return -1;
    }
    free(path_log);

    free(path_fis);
    return 0;
}

// bloques[]: lista ordenada de IDs de bloque físico; cant_bloques: cantidad.
int escribir_metadata_tag(const char* path_tag, int tamanio_bytes, const int* bloques, int cant_bloques, const char* estado) {
    char path_meta[512];
    snprintf(path_meta, sizeof(path_meta), "%s/metadata.config", path_tag);

    FILE* f = fopen(path_meta, "w");
    if (!f) { perror("fopen metadata"); return -1; }

    // Serializar BLOCKS=[a,b,c]
    // Armo lista
    char* blocks_str = string_new();
    string_append(&blocks_str, "[");
    for (int i = 0; i < cant_bloques; i++) {
        char tmp[32];
        snprintf(tmp, sizeof(tmp), "%d", bloques[i]);
        string_append(&blocks_str, tmp);
        if (i + 1 < cant_bloques) string_append(&blocks_str, ",");
    }
    string_append(&blocks_str, "]");

    fprintf(f, "TAMAÑO=%d\n", tamanio_bytes);
    fprintf(f, "BLOCKS=%s\n", blocks_str);
    fprintf(f, "ESTADO=%s\n", estado);

    free(blocks_str);
    fclose(f);
    return 0;
}

int inicializar_initial_file(void) {

    // Rutas
    char* path_files = generar_path(config_data_storage.PUNTO_MONTAJE, "files");
    if (!path_files) return -1;

    char* path_file = generar_path(path_files, "initial_file");
    mkdir(path_file, 0777);

    char* path_tag = generar_path(path_file, "BASE");
    mkdir(path_tag, 0777);

    char* path_logical = generar_path(path_tag, "logical_blocks");
    mkdir(path_logical, 0777);

    // Marcar bloque físico 0 como ocupado en el bitmap (si aún no lo está)
    if (!bitarray_test_bit(bitmap, 0)) { // Ver si necesitamos una funcion
        bitarray_set_bit(bitmap, 0);
        msync(bitmap_map, tamaño_bitmap, MS_SYNC);
    }

    // Hard link del lógico 0 al físico 0
    if (crear_hardlink_bloque_logico(0, path_logical, 0) == -1) { free(path_files); free(path_file); free(path_tag); free(path_logical); return -1; }

    // (Opcional pero recomendable para cumplir literal) Rellenar block0000 con '0' (ASCII 48)
    if (escribir_char_en_bloque_fisico(0, '0') == -1) {
        // no abortamos, ya está creado; logueá si querés
    }

    // Metadata: tamaño = 1 bloque; BLOCKS=[0]; ESTADO=COMMITED (inmutable)
    int bloques[1] = {0};
    if (escribir_metadata_tag(path_tag, config_data_superblock.BLOCK_SIZE, bloques, 1, "COMMITED") == -1) {
        free(path_files);
        free(path_file);
        free(path_tag);
        free(path_logical);
        return -1;
    }
    
    // Registro el hash del archivo inicial en MD5
    void* cero = calloc(1, config_data_superblock.BLOCK_SIZE);
    char* h0 = crypto_md5(cero, config_data_superblock.BLOCK_SIZE);
    registrar_bloque_hash(h0, 0);
    free(h0); free(cero);


    if (logger_storage) log_info(logger_storage, "## initial_file:BASE creado");
    free(path_files);
    free(path_file);
    free(path_tag);
    free(path_logical);
    return 0;
}


// ------- blocks_hash_index -------
void inicializar_blocks_hash_index() {
    // Si es FRESH_START, truncamos el archivo a 0 (modo "w")
    if (config_data_storage.FRESH_START) {
        FILE* f = fopen(path_blocks_hash_index, "w");
        if (!f) {
            log_error(logger_storage, "No se pudo crear blocks_hash_index.config");
            return;
        }
        fclose(f);
        log_debug(logger_storage, "Archivo blocks_hash_index.config reseteado.");
    }

    // Cargamos el config (sea nuevo o existente)
    config_blocks_hash_index = config_create(path_blocks_hash_index);
    if (!config_blocks_hash_index) {
        log_error(logger_storage, "Error al abrir blocks_hash_index.config");
        return;
    }
    
    if (config_data_storage.FRESH_START) {
        log_debug(logger_storage, "Index de bloques inicializado vacío.");
    } else {
        log_debug(logger_storage, "Index de bloques cargado. Claves: %d", config_keys_amount(config_blocks_hash_index));
    }
}


// Elimina cualquier entrada que apunte al bloque físico dado en blocks_hash_index.config
int eliminar_bloque_hash(int nro_bloque) {
    if (!path_blocks_hash_index) {
        log_error(logger_storage, "eliminar_bloque_hash: path_blocks_hash_index no inicializado");
        return -1;
    }

    size_t tmp_len = strlen(path_blocks_hash_index) + 5;
    char* tmp_path = malloc(tmp_len);
    if (!tmp_path) {
        log_error(logger_storage, "eliminar_bloque_hash: fallo malloc tmp_path");
        return -1;
    }
    snprintf(tmp_path, tmp_len, "%s.tmp", path_blocks_hash_index);

    FILE* src = fopen(path_blocks_hash_index, "r");
    if (!src) {
        log_error(logger_storage, "eliminar_bloque_hash: no se pudo abrir %s para lectura", path_blocks_hash_index);
        free(tmp_path);
        return -1;
    }
    FILE* dst = fopen(tmp_path, "w");
    if (!dst) {
        log_error(logger_storage, "eliminar_bloque_hash: no se pudo crear archivo temporal %s", tmp_path);
        fclose(src);
        free(tmp_path);
        return -1;
    }

    char linea[256];
    while (fgets(linea, sizeof(linea), src)) {
        char hash_leido[65];
        char bloque_str[32];
        if (sscanf(linea, "%64[^=]=%31s", hash_leido, bloque_str) == 2) {
            int nro = atoi(bloque_str + 5); // "blockNNNN"
            if (nro == nro_bloque) {
                log_debug(logger_storage, "eliminar_bloque_hash: eliminado mapeo a bloque %d (línea: %s)", nro_bloque, linea);
                continue; // omitimos esta línea
            }
        }
        fputs(linea, dst);
    }

    fclose(src);
    fclose(dst);

    if (rename(tmp_path, path_blocks_hash_index) != 0) {
        log_error(logger_storage, "eliminar_bloque_hash: no se pudo renombrar %s a %s", tmp_path, path_blocks_hash_index);
        remove(tmp_path);
        free(tmp_path);
        return -1;
    }

    log_debug(logger_storage, "eliminar_bloque_hash: entradas para block%04d eliminadas", nro_bloque);
    free(tmp_path);
    return 0;
}

void retardo(int retardo_time){
    usleep(retardo_time * 1000);
}

// ------------------ Deserializadores y wrappers de respuesta ------------------

int deserializar_create(t_paquete_worker* paquete, int* qid, char** out_name, char** out_tag) {
    if (!paquete || !qid || !out_name || !out_tag) return -1;
    int offset = 0;

    // 1. Leer Query ID
    memcpy(qid, paquete->buffer->stream + offset, sizeof(int)); 
    offset += sizeof(int);

    // 2. Leer File Name
    int len_name = 0;
    memcpy(&len_name, paquete->buffer->stream + offset, sizeof(int)); 
    offset += sizeof(int);
    
    *out_name = malloc(len_name + 1);
    memcpy(*out_name, paquete->buffer->stream + offset, len_name); 
    (*out_name)[len_name] = '\0'; 
    offset += len_name;

    // 3. Leer Tag Name
    int len_tag = 0;
    memcpy(&len_tag, paquete->buffer->stream + offset, sizeof(int)); 
    offset += sizeof(int);
    
    *out_tag = malloc(len_tag + 1);
    memcpy(*out_tag, paquete->buffer->stream + offset, len_tag); 
    (*out_tag)[len_tag] = '\0';
    
    return 0;
}

int deserializar_commit(t_paquete_worker* paquete, int* qid, char** out_name, char** out_tag) {
    return deserializar_create(paquete, qid, out_name, out_tag);
}

int deserializar_flush(t_paquete_worker* paquete, int* qid, char** out_name, char** out_tag) {
    return deserializar_create(paquete, qid, out_name, out_tag);
}

int deserializar_delete(t_paquete_worker* paquete, int* qid, char** out_name, char** out_tag) {
    return deserializar_create(paquete, qid, out_name, out_tag);
}

int deserializar_tag(
    t_paquete_worker* paquete,
    int* qid,
    char** file_origen, char** tag_origen,
    char** file_destino, char** tag_destino)
{
    if (!paquete || !qid || !file_origen || !tag_origen || !file_destino || !tag_destino)
        return -1;

    int offset = 0;

    // 1. Leer Query ID
    memcpy(qid, paquete->buffer->stream + offset, sizeof(int));
    offset += sizeof(int);

    // 2. Origen: File
    int len_file_origen = 0;
    memcpy(&len_file_origen, paquete->buffer->stream + offset, sizeof(int));
    offset += sizeof(int);

    *file_origen = malloc(len_file_origen + 1);
    memcpy(*file_origen, paquete->buffer->stream + offset, len_file_origen);
    (*file_origen)[len_file_origen] = '\0';
    offset += len_file_origen;

    // 3. Origen: Tag
    int len_tag_origen = 0;
    memcpy(&len_tag_origen, paquete->buffer->stream + offset, sizeof(int));
    offset += sizeof(int);

    *tag_origen = malloc(len_tag_origen + 1);
    memcpy(*tag_origen, paquete->buffer->stream + offset, len_tag_origen);
    (*tag_origen)[len_tag_origen] = '\0';
    offset += len_tag_origen;

    // 4. Destino: File
    int len_file_destino = 0;
    memcpy(&len_file_destino, paquete->buffer->stream + offset, sizeof(int));
    offset += sizeof(int);

    *file_destino = malloc(len_file_destino + 1);
    memcpy(*file_destino, paquete->buffer->stream + offset, len_file_destino);
    (*file_destino)[len_file_destino] = '\0';
    offset += len_file_destino;

    // 5. Destino: Tag
    int len_tag_destino = 0;
    memcpy(&len_tag_destino, paquete->buffer->stream + offset, sizeof(int));
    offset += sizeof(int);

    *tag_destino = malloc(len_tag_destino + 1);
    memcpy(*tag_destino, paquete->buffer->stream + offset, len_tag_destino);
    (*tag_destino)[len_tag_destino] = '\0';
    offset += len_tag_destino;

    return 0;
}


int deserializar_truncate(t_paquete_worker* paquete, int* qid, char** out_name, char** out_tag, int* out_new_size) {
    if (!paquete || !qid || !out_name || !out_tag || !out_new_size) return -1;
    int offset = 0;

    // 1. Leer Query ID
    memcpy(qid, paquete->buffer->stream + offset, sizeof(int)); 
    offset += sizeof(int);

    // 2. Leer File Name
    int len_name = 0;
    memcpy(&len_name, paquete->buffer->stream + offset, sizeof(int)); 
    offset += sizeof(int);
    
    *out_name = malloc(len_name + 1);
    memcpy(*out_name, paquete->buffer->stream + offset, len_name); 
    (*out_name)[len_name] = '\0'; 
    offset += len_name;

    // 3. Leer Tag Name
    int len_tag = 0;
    memcpy(&len_tag, paquete->buffer->stream + offset, sizeof(int)); 
    offset += sizeof(int);
    
    *out_tag = malloc(len_tag + 1);
    memcpy(*out_tag, paquete->buffer->stream + offset, len_tag); 
    (*out_tag)[len_tag] = '\0'; 
    offset += len_tag;

    // 4. Leer Nuevo Tamaño
    memcpy(out_new_size, paquete->buffer->stream + offset, sizeof(int));
    
    return 0;
}

int deserializar_write(t_paquete_worker* paquete, int* qid, char** out_name, char** out_tag, int* out_nro_bloque, void** out_data, int* out_size) {
    if (!paquete || !qid || !out_name || !out_tag || !out_nro_bloque || !out_data || !out_size) return -1;
    int offset = 0;

    // 1. Leer Query ID
    memcpy(qid, paquete->buffer->stream + offset, sizeof(int)); 
    offset += sizeof(int);

    // 2. Leer File Name
    int len_name = 0; 
    memcpy(&len_name, paquete->buffer->stream + offset, sizeof(int)); 
    offset += sizeof(int);
    
    *out_name = malloc(len_name + 1); 
    memcpy(*out_name, paquete->buffer->stream + offset, len_name); 
    (*out_name)[len_name] = '\0'; 
    offset += len_name;

    // 3. Leer Tag Name
    int len_tag = 0; 
    memcpy(&len_tag, paquete->buffer->stream + offset, sizeof(int)); 
    offset += sizeof(int);
    
    *out_tag = malloc(len_tag + 1); 
    memcpy(*out_tag, paquete->buffer->stream + offset, len_tag); 
    (*out_tag)[len_tag] = '\0'; 
    offset += len_tag;

    // 4. Leer Número de Bloque Lógico
    memcpy(out_nro_bloque, paquete->buffer->stream + offset, sizeof(int)); 
    offset += sizeof(int);

    // 5. Leer Tamaño de Datos
    memcpy(out_size, paquete->buffer->stream + offset, sizeof(int)); 
    offset += sizeof(int);

    // 6. Leer Datos
    *out_data = malloc(*out_size);
    memcpy(*out_data, paquete->buffer->stream + offset, *out_size);
    
    return 0;
}

int deserializar_read(t_paquete_worker* paquete, int* qid, char** out_name, char** out_tag, int* out_nro_bloque) {
    if (!paquete || !qid || !out_name || !out_tag || !out_nro_bloque) return -1;
    int offset = 0;

    // 1. Leer Query ID
    memcpy(qid, paquete->buffer->stream + offset, sizeof(int)); 
    offset += sizeof(int);

    // 2. Leer File Name
    int len_name = 0; 
    memcpy(&len_name, paquete->buffer->stream + offset, sizeof(int)); 
    offset += sizeof(int);
    
    *out_name = malloc(len_name + 1); 
    memcpy(*out_name, paquete->buffer->stream + offset, len_name); 
    (*out_name)[len_name] = '\0'; 
    offset += len_name;

    // 3. Leer Tag Name
    int len_tag = 0; 
    memcpy(&len_tag, paquete->buffer->stream + offset, sizeof(int)); 
    offset += sizeof(int);
    
    *out_tag = malloc(len_tag + 1); 
    memcpy(*out_tag, paquete->buffer->stream + offset, len_tag); 
    (*out_tag)[len_tag] = '\0'; 
    offset += len_tag;

    // 4. Leer Número de Bloque Lógico
    memcpy(out_nro_bloque, paquete->buffer->stream + offset, sizeof(int));
    
    return 0;
}

int enviar_respuesta_int_worker(int cliente, int value, t_log* logger) {
    return enviar_int(value, cliente, logger);
}

int enviar_respuesta_data_worker(int cliente, const void* data, int size, t_log* logger) {
    if (size < 0) return -1;

    // Armo el paquete
    t_paquete* paquete = malloc(sizeof(t_paquete));
    if (!paquete) return -1;

    t_buffer* buffer = malloc(sizeof(t_buffer));
    if (!buffer) {
        free(paquete);
        return -1;
    }

    buffer->size = (uint32_t) size;
    buffer->stream = NULL;

    if (size > 0) {
        buffer->stream = malloc(size);
        if (!buffer->stream) {
            free(buffer);
            free(paquete);
            return -1;
        }
        memcpy(buffer->stream, data, size);
    }

    paquete->codigo_operacion = READ; 
    paquete->buffer = buffer;

    // Serializo [op][size][payload]
    int bytes_totales = sizeof(int) + sizeof(uint32_t) + buffer->size;
    void* a_enviar = malloc(bytes_totales);
    if (!a_enviar) {
        if (buffer->stream) free(buffer->stream);
        free(buffer);
        free(paquete);
        return -1;
    }

    int offset = 0;
    memcpy(a_enviar + offset, &(paquete->codigo_operacion), sizeof(int));
    offset += sizeof(int);

    memcpy(a_enviar + offset, &(paquete->buffer->size), sizeof(uint32_t));
    offset += sizeof(uint32_t);

    if (buffer->size > 0) {
        memcpy(a_enviar + offset, paquete->buffer->stream, buffer->size);
        offset += buffer->size;
    }

    log_debug(logger, "Enviando respuesta READ al Worker. OpCode=%d, size=%u",
              paquete->codigo_operacion, paquete->buffer->size);

    int enviados = send(cliente, a_enviar, bytes_totales, 0);
    if (enviados == -1) {
        log_error(logger, "Error enviando datos al worker");
    }

    // Liberar
    free(a_enviar);
    if (buffer->stream) free(buffer->stream);
    free(buffer);
    free(paquete);
    
    return (enviados == -1) ? -1 : 0;
}

// Enviar status de READ como paquete con opcode READ y buffer size = sizeof(int)
int enviar_read_status_packet(int cliente, int status, t_log* logger) {
    t_paquete* paquete = malloc(sizeof(t_paquete));
    if (!paquete) return -1;
    t_buffer* buffer = malloc(sizeof(t_buffer));
    if (!buffer) { free(paquete); return -1; }
    buffer->size = sizeof(int);
    buffer->stream = malloc(sizeof(int));
    if (!buffer->stream) { free(buffer); free(paquete); return -1; }
    memcpy(buffer->stream, &status, sizeof(int));
    paquete->codigo_operacion = READ; // reutilizamos mismo opcode
    paquete->buffer = buffer;

    int bytes_totales = sizeof(int) + sizeof(uint32_t) + buffer->size;
    void* a_enviar = malloc(bytes_totales);
    if (!a_enviar) {
        free(buffer->stream); free(buffer); free(paquete); return -1;
    }
    int offset = 0;
    memcpy(a_enviar + offset, &paquete->codigo_operacion, sizeof(int)); offset += sizeof(int);
    memcpy(a_enviar + offset, &buffer->size, sizeof(uint32_t)); offset += sizeof(uint32_t);
    memcpy(a_enviar + offset, buffer->stream, buffer->size);

    log_debug(logger, "Enviando status READ al Worker. OpCode=%d, status=%d", paquete->codigo_operacion, status);
    int enviados = send(cliente, a_enviar, bytes_totales, 0);
    if (enviados == -1) {
        log_error(logger, "Error enviando status READ al worker");
    }
    free(a_enviar);
    free(buffer->stream); free(buffer); free(paquete);
    return (enviados == -1) ? -1 : 0;
}


// Devuelve el número de bloque físico al que apunta un archivo lógico (busca por inode)
int obtener_bloque_fisico_de_logico(const char* path_logico) {
    struct stat st_log;
    if (stat(path_logico, &st_log) != 0) return -1;

    int cantidad_bloques = config_data_superblock.FS_SIZE / config_data_superblock.BLOCK_SIZE;
    for (int i = 0; i < cantidad_bloques; i++) {
        char* path_fis = path_block_fisico(i);
        if (!path_fis) continue;
        struct stat st_fis;
        if (stat(path_fis, &st_fis) == 0) {
            if (st_fis.st_ino == st_log.st_ino && st_fis.st_dev == st_log.st_dev) {
                free(path_fis);
                return i;
            }
        }
        free(path_fis);
    }
    return -1;
}

// COMMIT: deduplicación por hash y marcado COMMITED
int storage_commit_tag(int query_id, const char* file_name, const char* tag_name) {
    if (!file_name || !tag_name) return STR_ERR_FALTA_ARGUMENTOS;

    pthread_mutex_lock(&files_mtx);

    char* path_files   = generar_path(config_data_storage.PUNTO_MONTAJE, "files");
    char* path_file    = generar_path(path_files, file_name);
    char* path_tag     = generar_path(path_file, tag_name);
    char* path_logical = generar_path(path_tag, "logical_blocks");

    struct stat st;
    if (stat(path_file, &st) != 0) {
        free(path_files); free(path_file); free(path_tag); free(path_logical);
        pthread_mutex_unlock(&files_mtx);
        return ST_ERR_FILE_TAG_INEXISTENTE;
    }

    if (stat(path_tag, &st) != 0) {
        free(path_files); free(path_file); free(path_tag); free(path_logical);
        pthread_mutex_unlock(&files_mtx);
        return ST_ERR_FILE_TAG_INEXISTENTE;
    }

    DIR* d = opendir(path_logical);

    struct dirent* ent;
    while ((ent = readdir(d)) != NULL) {
        if (!strcmp(ent->d_name,".") || !strcmp(ent->d_name,"..")) continue;

        char* path_log = generar_path(path_logical, ent->d_name);
        int nro_logico = atoi(ent->d_name); 

        // leer bloque lógico
        FILE* f = fopen(path_log, "rb");
        if (!f) { free(path_log); continue; }
        fseek(f, 0, SEEK_END);
        size_t size = ftell(f);
        fseek(f, 0, SEEK_SET);
        void* contenido = malloc(size);
        fread(contenido, 1, size, f);
        fclose(f);

        // hash MD5 del contenido
        char* hash = crypto_md5(contenido, size);

        int bloque_existente = buscar_bloque_por_hash(hash);
        int bloque_actual    = obtener_bloque_fisico_de_logico(path_log);

        if (bloque_existente != -1 && bloque_existente != bloque_actual) {
            // Reapuntar lógico al bloque existente
            char* path_exist = path_block_fisico(bloque_existente);
            if (path_exist) {
                unlink(path_log);
                if (link(path_exist, path_log) == -1) {
                    log_warning(logger_storage, "COMMIT: no se pudo linkear %s -> %s", path_exist, path_log);
                }
                free(path_exist);

                log_info(logger_storage, "## %d - %s:%s Bloque Lógico %d se reasigna de %d a %d", query_id, file_name, tag_name, nro_logico, bloque_actual, bloque_existente);
            }
            // Si el bloque actual quedó sin referencias lógicas, liberarlo (y limpiar índice), excepto 0
            if (bloque_actual >= 0 && bloque_actual != 0) {
                char* path_act = path_block_fisico(bloque_actual);
                if (path_act) {
                    struct stat stact;
                    if (stat(path_act, &stact) == 0 && stact.st_nlink <= 1) {
                        liberar_bloque(bloque_actual);
                        eliminar_bloque_hash(bloque_actual);
                        log_info(logger_storage, "## %d - Bloque Físico Liberado %d", query_id, bloque_actual);
                    }
                    free(path_act);
                }
            }
        } else if (bloque_existente == -1) {
            // Registrar hash del bloque actual (ocupar en bitmap)
            if (bloque_actual >= 0) {
                registrar_bloque_hash(hash, bloque_actual);
                ocupar_bloque(bloque_actual);
                log_info(logger_storage, "## %d - Bloque Físico Registrado %d", query_id, bloque_actual);
            }
        }


        free(contenido); free(hash); free(path_log);
        retardo(config_data_storage.RETARDO_ACCESO_BLOQUE);
    }
    closedir(d);

    // Recalcular físicos 
    int* arr = NULL; int cant = 0;
    d = opendir(path_logical);
    if (d) {
        struct dirent* e;
        while ((e = readdir(d)) != NULL) if (e->d_type == DT_REG) cant++;
        rewinddir(d);
        arr = (int*) malloc(sizeof(int) * (cant>0?cant:1));
        int idx = 0;
        while ((e = readdir(d)) != NULL) {
            if (e->d_type == DT_REG) {
                char* p = generar_path(path_logical, e->d_name);
                int b = obtener_bloque_fisico_de_logico(p);
                if (b < 0) b = 0;
                arr[idx++] = b;
                free(p);
            }
        }
        closedir(d);
    }
    int tamanio_bytes = cant * config_data_superblock.BLOCK_SIZE;

    // FLUSH PREVIO AL COMMIT

 /*   pthread_mutex_unlock(&files_mtx);
    int rc_flush = storage_flush_tag(file_name, tag_name);
    if (rc_flush != 1) {
        log_warning(logger_storage, "COMMIT: flush previo falló o parcial en %s/%s", file_name, tag_name);
    }

    pthread_mutex_lock(&files_mtx);*/

    //  Escribir metadata con ESTADO=COMMITED 
    if (escribir_metadata_tag(path_tag, tamanio_bytes, arr, cant, "COMMITED") == -1) {
        if (arr) free(arr);
        free(path_files); free(path_file); free(path_tag); free(path_logical);
        pthread_mutex_unlock(&files_mtx);
        return ST_ERR_SIN_ESPACIO;
    }
    char* meta = generar_path(path_tag, "metadata.config");
    int fdm = open(meta, O_RDONLY);
    if (fdm != -1) { (void) fsync(fdm); close(fdm); }
    free(meta);

    if (arr) free(arr);
    free(path_files); free(path_file); free(path_tag); free(path_logical);

    pthread_mutex_unlock(&files_mtx);
    log_info(logger_storage, "## %d - Commit de File:Tag %s:%s", query_id, file_name, tag_name);
    return 1;
}


// Escritura de bloque lógico: copy-on-write si el bloque físico tiene >1 links
int storage_write_block(int query_id, const char* file_name, const char* tag_name, int nro_logico, const void* buffer, int buffer_size) {
    if (!file_name || !tag_name || !buffer) return STR_ERR_FALTA_ARGUMENTOS;
    if (buffer_size < 0 || buffer_size > config_data_superblock.BLOCK_SIZE) return ST_ERR_FUERA_LIMITE;

    pthread_mutex_lock(&files_mtx);

    char* path_files = generar_path(config_data_storage.PUNTO_MONTAJE, "files");

    char* meta = NULL; 
    {
        size_t len = strlen(path_files)+1+strlen(file_name)+1+strlen(tag_name)+1+strlen("metadata.config")+1;
        meta = malloc(len);
        snprintf(meta, len, "%s/%s/%s/metadata.config", path_files, file_name, tag_name);
    }
    FILE* fm = fopen(meta, "r");
    if (!fm) { 
        free(meta); free(path_files); pthread_mutex_unlock(&files_mtx); return ST_ERR_FILE_TAG_INEXISTENTE; 
    }
    char estado[64] = ""; char line[256];
    while (fgets(line, sizeof(line), fm)) if (!strncmp(line,"ESTADO=",7)) strncpy(estado, line+7, sizeof(estado)-1);
    fclose(fm);
    for (char* p=estado; *p; ++p) if (*p=='\n'||*p=='\r') *p='\0';
    if (!strcmp(estado,"COMMITED")) { 
        free(meta); free(path_files); pthread_mutex_unlock(&files_mtx); return ST_ERR_ESCRITURA_NO_PERMITIDA; 
    }

    char* path_logdir = NULL;
    {
        size_t len = strlen(path_files)+1+strlen(file_name)+1+strlen(tag_name)+1+strlen("logical_blocks")+1;
        path_logdir = malloc(len);
        snprintf(path_logdir, len, "%s/%s/%s/logical_blocks", path_files, file_name, tag_name);
    }

    struct dirent **namelist = NULL;
    int n = scandir(path_logdir, &namelist, NULL, alphasort);
    
    if (n < 0) { 
        free(path_logdir); free(meta); free(path_files); 
        pthread_mutex_unlock(&files_mtx); 
        return ST_ERR_FILE_TAG_INEXISTENTE;
    }

    int cant_bloques = 0;
    for (int i = 0; i < n; i++) {
        char *dot = strrchr(namelist[i]->d_name, '.');
        if (dot && strcmp(dot, ".dat") == 0) cant_bloques++;
        free(namelist[i]);
    }
    free(namelist);

    if (nro_logico < 0 || nro_logico >= cant_bloques) {
        free(path_logdir); free(meta); free(path_files); 
        pthread_mutex_unlock(&files_mtx); 
        return ST_ERR_FUERA_LIMITE;
    }

    char* path_log = NULL; 
    {
        size_t len = strlen(path_logdir)+1+12+1;
        path_log = malloc(len);
        snprintf(path_log, len, "%s/%06d.dat", path_logdir, nro_logico);
    }

    int bloque_actual = obtener_bloque_fisico_de_logico(path_log);
    if (bloque_actual < 0) {
        free(path_log); free(path_logdir); free(meta); free(path_files);
        pthread_mutex_unlock(&files_mtx);
        return -1;
    }

    char* path_fis = path_block_fisico(bloque_actual);
    struct stat st_fis;
    if (stat(path_fis, &st_fis) != 0) {
        free(path_fis); free(path_log); free(path_logdir); free(meta); free(path_files);
        pthread_mutex_unlock(&files_mtx);
        return -1;
    }

    if (st_fis.st_nlink > 2 || bloque_actual == 0) { 
        int nuevo = buscar_bloque_libre();
        if (nuevo == -1) { 
             free(path_fis); free(path_log); free(path_logdir); free(meta); free(path_files); 
             pthread_mutex_unlock(&files_mtx);
             return ST_ERR_SIN_ESPACIO;
        }

        char* pn = path_block_fisico(nuevo);
        int fd = open(pn, O_RDWR);
        if (fd == -1) {
             free(pn); free(path_fis); free(path_log); free(path_logdir); free(meta); free(path_files); 
             pthread_mutex_unlock(&files_mtx);
             return -1;
        }
        
        void* map = mmap(NULL, config_data_superblock.BLOCK_SIZE, PROT_READ|PROT_WRITE, MAP_SHARED, fd, 0);
        if (map == MAP_FAILED) {
             close(fd); free(pn); free(path_fis); free(path_log); free(path_logdir); free(meta); free(path_files); 
             pthread_mutex_unlock(&files_mtx);
             return -1;
        }

        memset(map, '0', config_data_superblock.BLOCK_SIZE); 
        memcpy(map, buffer, buffer_size);
        msync(map, config_data_superblock.BLOCK_SIZE, MS_SYNC);
        munmap(map, config_data_superblock.BLOCK_SIZE);
        close(fd);

        ocupar_bloque(nuevo);
        log_info(logger_storage, "## %d - Bloque Físico Reservado %d", query_id, nuevo);
        if (unlink(path_log) != 0) log_warning(logger_storage, "Fallo unlink %s", path_log);
        log_info(logger_storage, "## %d - Hard Link Eliminado %s:%s Se eliminó el hard link del bloque lógico %d al bloque físico %d", query_id, file_name, tag_name, nro_logico, bloque_actual);
        if (link(pn, path_log) != 0) log_warning(logger_storage, "Fallo link %s -> %s", pn, path_log);
        log_info(logger_storage, "## %d - Hard Link Agregado %s:%s Se agregó el hard link del bloque lógico %d al bloque físico %d", query_id, file_name, tag_name, nro_logico, nuevo);
        
        free(pn);
    } else {
        int fd = open(path_fis, O_RDWR);
        void* map = mmap(NULL, config_data_superblock.BLOCK_SIZE, PROT_READ|PROT_WRITE, MAP_SHARED, fd, 0);
        if (map != MAP_FAILED) {
            memset(map, '0', config_data_superblock.BLOCK_SIZE);
            memcpy(map, buffer, buffer_size);
            msync(map, config_data_superblock.BLOCK_SIZE, MS_SYNC);
            munmap(map, config_data_superblock.BLOCK_SIZE);
        }
        close(fd);
    }
    
    retardo(config_data_storage.RETARDO_ACCESO_BLOQUE);


    free(path_fis);
    free(path_log);

    namelist = NULL;
    n = scandir(path_logdir, &namelist, NULL, alphasort);
    
    int* arr = NULL;
    int contador_reales = 0;
    
    if (n > 0) {
        arr = malloc(sizeof(int) * n);
        for (int i = 0; i < n; i++) {
            char *dot = strrchr(namelist[i]->d_name, '.');
            if (dot && strcmp(dot, ".dat") == 0) {
                char* p = generar_path(path_logdir, namelist[i]->d_name);
                int b = obtener_bloque_fisico_de_logico(p);
                if (b < 0) b = 0; 
                arr[contador_reales++] = b;
                free(p);
            }
            free(namelist[i]);
        }
        free(namelist);
    } else {
        if(namelist) free(namelist);
    }

    char* path_tag = generar_path(path_files, file_name);
    char* path_tag_final = generar_path(path_tag, tag_name);
    
    int tamanio_bytes = contador_reales * config_data_superblock.BLOCK_SIZE;
    
    if (escribir_metadata_tag(path_tag_final, tamanio_bytes, arr, contador_reales, "WORK_IN_PROGRESS") == -1) {
        log_warning(logger_storage, "WRITE: no se pudo actualizar metadata");
    }

    log_info(logger_storage, "## %d - Bloque Lógico Escrito %s:%s Número de Bloque: %d", query_id, file_name, tag_name, nro_logico);

    if (arr) free(arr);
    free(path_tag_final); free(path_tag);
    free(path_logdir); free(meta); free(path_files);
    

    pthread_mutex_unlock(&files_mtx);
    return 1;
}


// Lectura de bloque lógico: devuelve buffer (liberar por caller) y size
int storage_read_block(int query_id, const char* file_name, const char* tag_name, int nro_logico, void** out_buffer, int* out_size) {
    if (!file_name || !tag_name || !out_buffer || !out_size) return STR_ERR_FALTA_ARGUMENTOS;

    pthread_mutex_lock(&files_mtx);
    char* path_files = generar_path(config_data_storage.PUNTO_MONTAJE, "files");
    char* path_file    = generar_path(path_files, file_name);
    char* path_tag     = generar_path(path_file, tag_name);


    struct stat st;
    if (stat(path_file, &st) != 0) {
        free(path_files); free(path_file); free(path_tag); 
        pthread_mutex_unlock(&files_mtx);
        return ST_ERR_FILE_TAG_INEXISTENTE;
    }

    if (stat(path_tag, &st) != 0) {
        free(path_files); free(path_file); free(path_tag); 
        pthread_mutex_unlock(&files_mtx);
        return ST_ERR_FILE_TAG_INEXISTENTE;
    }
    char* path_logdir = NULL;{
        size_t len = strlen(path_files)+1+strlen(file_name)+1+strlen(tag_name)+1+strlen("logical_blocks")+1;
        path_logdir = malloc(len);
        snprintf(path_logdir, len, "%s/%s/%s/logical_blocks", path_files, file_name, tag_name);
    }

    int cant_bloques = 0;
    DIR* d = opendir(path_logdir);
    if (d) { struct dirent* e; while((e=readdir(d))!=NULL) if (e->d_type==DT_REG) cant_bloques++; closedir(d); }
    if (nro_logico < 0 || nro_logico >= cant_bloques) {
        free(path_logdir); free(path_files); free(path_file); free(path_tag); 
        pthread_mutex_unlock(&files_mtx);
        return ST_ERR_FUERA_LIMITE;
    }

    char* path_log = NULL; {
        size_t len = strlen(path_logdir)+1+12+1;
        path_log = malloc(len);
        snprintf(path_log, len, "%s/%06d.dat", path_logdir, nro_logico);
    }

    FILE* f = fopen(path_log, "rb");
    if (!f) { free(path_log); free(path_logdir); free(path_files); free(path_file); free(path_tag);  pthread_mutex_unlock(&files_mtx); return ST_ERR_FILE_TAG_INEXISTENTE; }
    fseek(f, 0, SEEK_END);
    int size = ftell(f);
    fseek(f, 0, SEEK_SET);
    void* buf = malloc(size);
    fread(buf, 1, size, f);
    fclose(f);

    retardo(config_data_storage.RETARDO_ACCESO_BLOQUE);

    *out_buffer = buf;
    *out_size = size;

    log_info(logger_storage, "## %d - Bloque Lógico Leído %s:%s Número de Bloque: %d", query_id, file_name, tag_name, nro_logico);

    free(path_log); free(path_logdir); free(path_files); free(path_file); free(path_tag); 
    pthread_mutex_unlock(&files_mtx);
    return 1;
}

// Elimina el tag completo: borra logical_blocks y metadata; libera bloques físicos sin referencias
int storage_delete_tag(int query_id, const char* file_name, const char* tag_name) {
    if (!file_name || !tag_name) return STR_ERR_FALTA_ARGUMENTOS;
    
    pthread_mutex_lock(&files_mtx);

    char* path_files  = generar_path(config_data_storage.PUNTO_MONTAJE, "files");
    char* path_file   = generar_path(path_files, file_name);
    char* path_tag    = generar_path(path_file, tag_name);
    char* path_logical= generar_path(path_tag, "logical_blocks");

    struct stat st;
    if (stat(path_tag, &st) != 0) {
        free(path_files); free(path_file); free(path_tag); free(path_logical);
        pthread_mutex_unlock(&files_mtx);
        return ST_ERR_FILE_TAG_INEXISTENTE;
    }

    if (stat(path_file, &st) != 0) {
        free(path_files); free(path_file); free(path_tag); free(path_logical);
        pthread_mutex_unlock(&files_mtx);
        return ST_ERR_FILE_TAG_INEXISTENTE;
    }

    DIR* d = opendir(path_logical);
    if (d) {
        struct dirent* ent;
        while ((ent = readdir(d)) != NULL) {
            if (!strcmp(ent->d_name,".") || !strcmp(ent->d_name,"..")) continue;
            char* path_log = generar_path(path_logical, ent->d_name);

            int bloque = obtener_bloque_fisico_de_logico(path_log);
            if (unlink(path_log) != 0) {
                log_warning(logger_storage, "DELETE: no se pudo unlink %s", path_log);
            } else {
                retardo(config_data_storage.RETARDO_ACCESO_BLOQUE);
                if (bloque >= 0 && bloque != 0) {
                    char* pf = path_block_fisico(bloque);
                    if (pf) {
                        struct stat stf;
                        if (stat(pf, &stf) == 0 && stf.st_nlink <= 1) {
                            liberar_bloque(bloque);
                            eliminar_bloque_hash(bloque);
                            log_info(logger_storage, "## %d - Bloque Físico Liberado %d", query_id, bloque);
                        }
                        free(pf);
                    }
                }
            }
            free(path_log);
        }
        closedir(d);
    }

    // borrar metadata y dirs
    char* meta = generar_path(path_tag, "metadata.config");
    remove(meta);
    char* path_logdir = generar_path(path_tag, "logical_blocks");
    rmdir(path_logdir);
    rmdir(path_tag);

    free(meta); free(path_logdir);
    free(path_files); free(path_file); free(path_tag);
    pthread_mutex_unlock(&files_mtx);
    log_info(logger_storage, "## %d - Tag Eliminado %s:%s", query_id, file_name, tag_name);
    return 1;
}

// Fuerza la persistencia de lo escrito en disco para un File/Tag.
// No cambia el ESTADO (si está WIP, sigue WIP).
/*int storage_flush_tag(const char* file_name, const char* tag_name) {
    if (!file_name || !tag_name) return STR_ERR_FALTA_ARGUMENTOS;

    pthread_mutex_lock(&files_mtx);

    // files/<file>/<tag>/logical_blocks
    char* path_files   = generar_path(config_data_storage.PUNTO_MONTAJE, "files");
    char* path_file    = generar_path(path_files, file_name);
    char* path_tag     = generar_path(path_file, tag_name);
    char* path_logical = generar_path(path_tag, "logical_blocks");
    
    struct stat st;
    if (stat(path_tag, &st) != 0) {
        free(path_files); free(path_file); free(path_tag); free(path_logical);
        pthread_mutex_unlock(&files_mtx);
        return ST_ERR_FILE_TAG_INEXISTENTE;
    }

    if (stat(path_file, &st) != 0) {
        free(path_files); free(path_file); free(path_tag); free(path_logical);
        pthread_mutex_unlock(&files_mtx);
        return ST_ERR_FILE_TAG_INEXISTENTE;
    }

    // fsync de cada archivo lógico
    DIR* d = opendir(path_logical);
    if (d) {
        struct dirent* ent;
        while ((ent = readdir(d)) != NULL) {
            if (!strcmp(ent->d_name, ".") || !strcmp(ent->d_name, "..")) continue;
            char* p = generar_path(path_logical, ent->d_name);
            int fd = open(p, O_RDONLY);
            if (fd != -1) {
                (void) fsync(fd);
                close(fd);
            }
            retardo(config_data_storage.RETARDO_ACCESO_BLOQUE);
            free(p);
        }
        closedir(d);
    }

    // msync + fsync del bitmap
    if (bitmap_map && tamaño_bitmap > 0) {
        msync(bitmap_map, tamaño_bitmap, MS_SYNC);
    }
    if (bitmap_archivo != -1) {
        (void) fsync(bitmap_archivo);
    }

    // fsync del blocks_hash_index.config
    if (path_blocks_hash_index) {
        int fd_idx = open(path_blocks_hash_index, O_RDONLY);
        if (fd_idx != -1) {
            (void) fsync(fd_idx);
            close(fd_idx);
        }
    }

    free(path_logical);
    free(path_tag);
    free(path_file);
    free(path_files);

    pthread_mutex_unlock(&files_mtx);
    log_info(logger_storage, "FLUSH: %s/%s persistido", file_name, tag_name);
    return 1;
}
*/
// Fuerza persistencia de TODO el Storage.
int storage_flush_all(void) {
    retardo(config_data_storage.RETARDO_OPERACION);
    pthread_mutex_lock(&files_mtx);

    char* path_files = generar_path(config_data_storage.PUNTO_MONTAJE, "files");
    DIR* dfiles = opendir(path_files);
    if (dfiles) {
        struct dirent* enf;
        while ((enf = readdir(dfiles)) != NULL) {
            if (!strcmp(enf->d_name,".") || !strcmp(enf->d_name,"..")) continue;

            // files/<file>
            char* path_file = generar_path(path_files, enf->d_name);
            DIR* dfile = opendir(path_file);
            if (!dfile) { free(path_file); continue; }

            struct dirent* ent;
            while ((ent = readdir(dfile)) != NULL) {
                if (!strcmp(ent->d_name,".") || !strcmp(ent->d_name,"..")) continue;

                // files/<file>/<tag>/logical_blocks
                char* path_tag     = generar_path(path_file, ent->d_name);
                char* path_logical = generar_path(path_tag, "logical_blocks");

                DIR* dtag = opendir(path_logical);
                if (dtag) {
                    struct dirent* e2;
                    while ((e2 = readdir(dtag)) != NULL) {
                        if (!strcmp(e2->d_name,".") || !strcmp(e2->d_name,"..")) continue;
                        char* p = generar_path(path_logical, e2->d_name);
                        int fd = open(p, O_RDONLY);
                        if (fd != -1) { (void) fsync(fd); close(fd); }
                        retardo(config_data_storage.RETARDO_ACCESO_BLOQUE);
                        free(p);
                    }
                    closedir(dtag);
                }

                // fsync metadata.config y dir del tag
                char* meta = generar_path(path_tag, "metadata.config");
                int fdm = open(meta, O_RDONLY);
                if (fdm != -1) { (void) fsync(fdm); close(fdm); }
                int fdd = open(path_tag, O_RDONLY);
                if (fdd != -1) { (void) fsync(fdd); close(fdd); }

                free(meta);
                free(path_logical);
                free(path_tag);
            }
            closedir(dfile);
            free(path_file);
        }
        closedir(dfiles);
    }

    // msync+fsync del bitmap
    if (bitmap_map && tamaño_bitmap > 0) {
        msync(bitmap_map, tamaño_bitmap, MS_SYNC);
    }
    if (bitmap_archivo != -1) {
        (void) fsync(bitmap_archivo);
    }

    // fsync del blocks_hash_index.config
    if (path_blocks_hash_index) {
        int fd_idx = open(path_blocks_hash_index, O_RDONLY);
        if (fd_idx != -1) { (void) fsync(fd_idx); close(fd_idx); }
    }

    free(path_files);
    pthread_mutex_unlock(&files_mtx);
    log_info(logger_storage, "FLUSH: global persistido");
    return 1;
}


// Cierra y libera todos los recursos del Storage.
int storage_end(void) {
    // Flush global final 
    (void) storage_flush_all();

    // Destruir bitmap 
    destruir_bitmap();

    // Cerrar y limpiar blocks_hash_index 
    if (config_blocks_hash_index) {
        config_destroy(config_blocks_hash_index);
        config_blocks_hash_index = NULL;
    }
    if (path_blocks_hash_index) {
        free(path_blocks_hash_index);
        path_blocks_hash_index = NULL;
    }

    // Logger
    if (logger_storage) {
        log_info(logger_storage, "END: Storage finalizado correctamente");
        log_destroy(logger_storage);
        logger_storage = NULL;
    }
    return 0;
}


// Dado un contenido, retorna bloque físico asociado
int obtener_bloque_por_contenido(const char* contenido, size_t size) {
    //calcular md5 del contenido
    char* hash = crypto_md5((void*)contenido, size);
    //chequeo error
    
    int nro_bloque = buscar_bloque_por_hash(hash);

    if (nro_bloque != -1) {
        log_debug(logger_storage, "Contenido duplicado, se reutiliza bloque físico %d", nro_bloque);
        free(hash);
        return nro_bloque;
        // TODO: implementar el resto del COMMIT por fuera...
    }

    // No existe, buscar y asignar nuevo bloque fisico
    int bloque_libre = buscar_bloque_libre();
    if (bloque_libre == -1) {
        log_warning(logger_storage, "Sin espacio libre para nuevo bloque");
        free(hash);
        return ST_ERR_SIN_ESPACIO;
    }

    char* path_fis = path_block_fisico(bloque_libre);
    int fd = open(path_fis, O_RDWR);
    if (fd == -1) { 
        perror("open bloque"); 
        free(path_fis); 
        free(hash); 
        return -1;
    }
    write(fd, contenido, strlen(contenido));
    close(fd);
    free(path_fis);

    // Marcar ocupado y registrar hash
    ocupar_bloque(bloque_libre);
    registrar_bloque_hash(hash, bloque_libre);

    log_info(logger_storage, "Nuevo contenido -> bloque físico %d (hash=%s)", bloque_libre, hash);
    free(hash);
    return bloque_libre;
}
// Cuando el hash del bloque logico ya esta en el index.config (contenido deduplicado), simplemente devuelve el nro de bloque fisico preexistente (no hace nada).
// Cuando NO está en el index (contenido nuevo), marca el bloque fisico linkeado como ocupado (actualiza bitmap) y registra el hash en el index.config.

// Busca si un hash ya existe, devuelve el número de bloque físico o -1
int buscar_bloque_por_hash(const char* hash) {
    if (!hash || !path_blocks_hash_index) {
        log_error(logger_storage, "buscar_bloque_por_hash: argumentos inválidos");
        return -1;
    }

    FILE* f = fopen(path_blocks_hash_index, "r");
    if (!f) {
        log_error(logger_storage, "No se pudo abrir %s para lectura", path_blocks_hash_index);
        return -1;
    }

    char linea[128];
    while (fgets(linea, sizeof(linea), f)) {
        char hash_leido[65], bloque[32];
        if (sscanf(linea, "%64[^=]=%31s", hash_leido, bloque) == 2) {
            if (strcmp(hash_leido, hash) == 0) {
                fclose(f);
                int nro = atoi(bloque + 5); // "blockXXXX" -> XXXX
                log_debug(logger_storage, "Hash %s encontrado -> bloque físico %d", hash, nro);
                return nro;
            }
        }
    }

    fclose(f);
    log_debug(logger_storage, "Hash %s no encontrado en índice", hash);
    return -1;
}

// Registra un nuevo hash -> bloque físico
void registrar_bloque_hash(const char* hash, int nro_bloque) {
    if (!hash || !path_blocks_hash_index) {
        log_error(logger_storage, "registrar_bloque_hash: argumentos inválidos");
        return;
    }

    FILE* f = fopen(path_blocks_hash_index, "a");
    if (!f) {
        log_error(logger_storage, "No se pudo abrir %s para escritura", path_blocks_hash_index);
        return;
    }

    fprintf(f, "%s=block%04d\n", hash, nro_bloque);
    fflush(f);
    log_debug(logger_storage, "Hash %s -> bloque físico %d registrado correctamente", hash, nro_bloque);
    fclose(f);
}

void test_obtener_bloque() { // Se podria mejorar pasandole la ruta del bloque logico por parametro, y probarla con varios bloques logicos distintos.

    const char* path_bloque = "/home/utnso/storage/files/initial_file/BASE/logical_blocks/000000.dat";
    
    // Abrir el archivo del bloque lógico
    FILE* f = fopen(path_bloque, "rb");
    if (!f) {
        perror("Error abriendo bloque lógico");
        return;
    }

    // Calcular tamaño del bloque
    fseek(f, 0, SEEK_END);
    size_t size = ftell(f);
    fseek(f, 0, SEEK_SET);

    // Leer el contenido completo
    void* contenido = malloc(size);
    fread(contenido, 1, size, f);
    fclose(f);

    // Llamar a la función que calcula hash / deduplica
    int bloque_fisico = obtener_bloque_por_contenido(contenido, size);
    printf("Bloque físico obtenido: %d\n", bloque_fisico);
    free(contenido);

    // Para probar rápido la deduplicación:
    
    // char* contenido = "Holaaaaa";
    // size_t size = strlen(contenido);
    // int bloque1 = obtener_bloque_por_contenido(contenido, size);
    // int bloque2 = obtener_bloque_por_contenido(contenido, size);
}
