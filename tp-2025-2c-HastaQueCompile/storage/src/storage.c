#include <utils/utilsStorage.h>

config_storage config_data_storage;
config_superblock config_data_superblock;
t_log* logger_storage;


static void enviar_paquete_al_worker(int fd, int opcode, const void* payload, uint32_t size) {
    t_paquete* p = malloc(sizeof(t_paquete));
    t_buffer* b = malloc(sizeof(t_buffer));
    p->codigo_operacion = opcode;
    b->size = size;
    b->stream = NULL;
    if (size > 0) {
        b->stream = malloc(size);
        memcpy(b->stream, payload, size);
    }
    p->buffer = b;

    int total = sizeof(int) + sizeof(uint32_t) + b->size;
    void* out = malloc(total);
    int off = 0;
    memcpy(out + off, &p->codigo_operacion, sizeof(int)); off += sizeof(int);
    memcpy(out + off, &p->buffer->size, sizeof(uint32_t)); off += sizeof(uint32_t);
    if (b->size > 0) memcpy(out + off, p->buffer->stream, p->buffer->size);
    send(fd, out, total, 0);

    free(out);
    if (b->stream) free(b->stream);
    free(b);
    free(p);
}

// Construye payload de READ único: [status:int][data_size:int][data] si status==1; si error solo [status]
static void construir_payload_read_unico(int status, const void* data, int data_size, void** out_payload, uint32_t* out_size) {
    if (status == 1 && data && data_size > 0) {
        uint32_t sz = sizeof(int) + sizeof(int) + (uint32_t)data_size;
        void* buf = malloc(sz);
        int off = 0;
        memcpy(buf + off, &status, sizeof(int)); off += sizeof(int);
        memcpy(buf + off, &data_size, sizeof(int)); off += sizeof(int);
        memcpy(buf + off, data, data_size);
        *out_payload = buf; *out_size = sz;
    } else {
        uint32_t sz = sizeof(int);
        void* buf = malloc(sz);
        memcpy(buf, &status, sizeof(int));
        *out_payload = buf; *out_size = sz;
    }
}

void *gestionar_hilo_worker(void *arg)
{   
    int cliente_worker = *(int *)arg;
    log_info(logger_storage, "## WORKER Conectado - FD del socket: %d", cliente_worker);
    
    while (1)
    {
        t_paquete_worker *paquete = recibir_paquete_worker(cliente_worker);
        if (!paquete)
            break;
        cod_operacion_worker operacion = paquete->codigo_operacion;
        log_info(logger_storage, "## Operación recibida de WORKER (FD=%d): %d", cliente_worker, operacion);
        int qid = -1;
        switch (operacion)
        {
        case TAM_BLOQUE: {
                int tam_pags = config_data_superblock.BLOCK_SIZE;
                enviar_respuesta_int_worker(cliente_worker, tam_pags, logger_storage);
                log_info(logger_storage, "## Enviado a Worker el tamaño del bloque: %d", tam_pags);
            } break;
        case CREATE: {
            char *name = NULL, *tag = NULL;
            if (deserializar_create(paquete, &qid, &name, &tag) == 0) {
                retardo(config_data_storage.RETARDO_OPERACION);
                int res = storage_create_file(qid, name, tag);
                enviar_respuesta_int_worker(cliente_worker, (res == 1) ? 1 : res, logger_storage);
            }
            free(name); free(tag);
        } break;
        case COMMIT: {
            char *name = NULL, *tag = NULL;
            if (deserializar_commit(paquete, &qid, &name, &tag) == 0) {
                retardo(config_data_storage.RETARDO_OPERACION);
                int res = storage_commit_tag(qid, name, tag);
                enviar_respuesta_int_worker(cliente_worker, (res == 1) ? 1 : res, logger_storage);
            }
            free(name); free(tag);
        } break;
        case TAG: {
            char *name_origen = NULL, *origen = NULL, *name_destino = NULL, *destino = NULL;
            if (deserializar_tag(paquete, &qid, &name_origen, &origen, &name_destino, &destino) == 0) {
                retardo(config_data_storage.RETARDO_OPERACION);
                int res = storage_tag_file(qid, name_destino, origen, destino);
                enviar_respuesta_int_worker(cliente_worker, (res == 1) ? 1 : res, logger_storage);
            }
            free(name_origen); free(origen); free(name_destino); free(destino);
        } break;
        case DELETE: {
            char *name = NULL, *tag = NULL;
            if (deserializar_delete(paquete, &qid, &name, &tag) == 0) {
                retardo(config_data_storage.RETARDO_OPERACION);
                int res = storage_delete_tag(qid, name, tag);
                enviar_respuesta_int_worker(cliente_worker, (res == 1) ? 1 : res, logger_storage);
            }
            free(name); free(tag);
        } break;
        case TRUNCATE: {
            char *name = NULL, *tag = NULL; int new_size = 0;
            if (deserializar_truncate(paquete, &qid, &name, &tag, &new_size) == 0) {
                // log_info(logger_storage, "NEW SIZE: %d", new_size);
                retardo(config_data_storage.RETARDO_OPERACION);
                int res = storage_truncate_file(qid, name, tag, new_size);
                enviar_respuesta_int_worker(cliente_worker, (res == 1) ? 1 : res, logger_storage);
            }
            free(name); free(tag);
        } break;
        case WRITE: {
            char *name = NULL, *tag = NULL; void* data = NULL; int size = 0; int nro = 0;
            if (deserializar_write(paquete, &qid, &name, &tag, &nro, &data, &size) == 0) {
                retardo(config_data_storage.RETARDO_OPERACION);
                int res = storage_write_block(qid, name, tag, nro, data, size);
                enviar_respuesta_int_worker(cliente_worker, (res == 1) ? 1 : res, logger_storage);
            }
            free(name); free(tag); free(data);
        } break;
        case READ: {
            char *name = NULL, *tag = NULL; int nro = 0;
            if (deserializar_read(paquete, &qid, &name, &tag, &nro) == 0) {
                retardo(config_data_storage.RETARDO_OPERACION);
                void* outbuf = NULL; int outsize = 0;
                int res = storage_read_block(qid, name, tag, nro, &outbuf, &outsize);
                
                int status = (res == 1) ? 1 : res;
                void* payload = NULL; uint32_t psize = 0;
                
                construir_payload_read_unico(status, outbuf, outsize, &payload, &psize);
                log_debug(logger_storage, "READ: enviando paquete único (status=%d, size=%u)", status, psize);
                enviar_paquete_al_worker(cliente_worker, READ, payload, psize);
                
                if (payload) free(payload);
                if (outbuf) free(outbuf);
            }
            free(name); free(tag);
        } break;
        case FLUSH:{
            char *name = NULL, *tag = NULL;
            if (deserializar_flush(paquete, &qid, &name, &tag) == 0) {
                retardo(config_data_storage.RETARDO_OPERACION);
                // Si decides implementar flush real, pásale qid: storage_flush_tag(qid, name, tag);
                int res = 1; 
                enviar_respuesta_int_worker(cliente_worker, (res == 1) ? 1 : res, logger_storage);
            }
            free(name); free(tag);
        } break;
        case END:{
            retardo(config_data_storage.RETARDO_OPERACION);
            int res = storage_end();
            enviar_respuesta_int_worker(cliente_worker, (res == 1) ? 1 : res, logger_storage);
        }   break;
        default:
            log_warning(logger_storage, "Operación desconocida recibida: %d", operacion);
            break;
        }

        free(paquete->buffer->stream);
        free(paquete->buffer);
        free(paquete);
    }
    log_warning(logger_storage, "WORKER desconectado (FD=%d)", cliente_worker);
    close(cliente_worker);
    return NULL;
}

int main(int argc, char* argv[]) {
    
    if(argc != 2)
    {
        printf("Error. Se debe ingresar la ruta al archivo de config como parametro de entrada.\n");
        return EXIT_FAILURE;
    }

    config_data_storage = inicializarConfiguracionStorage(argv[1]);
    
    t_log_level log_level = log_level_from_string(config_data_storage.LOG_LEVEL);
    logger_storage = log_create("storage.log", "storage", 1, log_level);

    inicializar_estructuras_storage();

    char* puerto = malloc(10); 
    sprintf(puerto, "%d", config_data_storage.PUERTO_ESCUCHA);
    int servidor_storage = iniciar_servidor(puerto, logger_storage);
    log_info(logger_storage, "Servidor de Storage escuchando en puerto %d", config_data_storage.PUERTO_ESCUCHA);

    free(puerto);

    while (1)
    {
        int cliente = esperar_cliente(servidor_storage, logger_storage);
        if (cliente < 0)
            continue;

        int resultado_handshake = recibir_cod_HS(WORKER, STORAGE, cliente, logger_storage);
        
        if(resultado_handshake == -1)
        {
            log_warning(logger_storage, "Handshake no válido. Cerrando cliente fd=%d", cliente);
            close(cliente);
            continue;
        }
        else
        { // worker
            pthread_t worker;
            pthread_create(&worker, NULL, gestionar_hilo_worker, &cliente);
            pthread_detach(worker);
            continue;
        }
    }

    close(servidor_storage);
}
