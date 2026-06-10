#include <utils/utilsQueryControl.h>

// Para ejecutar en Bash desde /src: ./bin/query_control [archivo_config] [path] [prioridad]
// Ej.: ./bin/query_control query.config QUERY_EJEMPLO 2

int main(int argc, char* argv[])
{
    if (argc < 4) {
        printf("Error. Se deben ingresar ruta del config, query y prioridad como parametros de entrada.\n");
        return EXIT_SUCCESS;
    }
    parametros.path_config = argv[1];
    parametros.path_query = argv[2];
    parametros.prioridad = atoi(argv[3]);

    iniciar_parametros_QC();

    log_info(logger_query, "Iniciando módulo Query Control.");
    log_info(logger_query, "- IP Master: %s", IP_master_QC);
    log_info(logger_query, "- puerto Master: %s", puerto_master_QC);
    log_info(logger_query, "- log level: %s", query_log_level);

    iniciar_conexion_con_master();

    pthread_t hilo_query;
    pthread_create(&hilo_query, NULL, escuchar_mensajes_master, NULL);
    pthread_join(hilo_query, NULL);

    terminar_programa();
    return EXIT_SUCCESS;
}