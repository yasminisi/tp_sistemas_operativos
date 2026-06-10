#include <utils/utilsMaster.h>

// Para ejecutar en Bash desde /src: ./bin/master [archivo_config]
// Ej.: ./bin/master master.config

int main(int argc, char* argv[])
{
    if(argc != 2)
    {
        printf("Error. Se debe ingresar la ruta al archivo de config como parametro de entrada.\n");
        return EXIT_FAILURE;
    }
    if((config_master = config_create(argv[1])) == NULL)
    {
        printf("Error. No se pudo crear el config (no se encontro el archivo en el path especificado).\n");
        return EXIT_FAILURE;
    }
    extraer_parametros_master();

    if((logger_master = log_create("master.log", "MASTER", true, log_level_from_string(master_log_level))) == NULL)
    {
        printf("Error. No se pudo crear el logger.\n");
        return EXIT_FAILURE;
    }
	mostrar_parametros_master();
    inicializar_planificador();
    
    if (iniciar_planificador(algoritmo_planificacion) != 0) {
        log_error(logger_master, "No se pudo iniciar el planificador");
        return EXIT_FAILURE;
    }
	if((fd_escucha = iniciar_servidor(puerto_escucha, logger_master)) == -1)
	{
		log_error(logger_master, "No se pudo iniciar el servidor.");
		return EXIT_FAILURE;
	}
	log_info(logger_master, "Servidor escuchando en %s. Esperando solicitudes de conexión.", puerto_escucha);

    if(lanzar_manejador_solicitudes())
	{
		log_error(logger_master, "No se pudo lanzar el hilo manejador de solicitudes.");
		return EXIT_FAILURE;
	}
    finalizar_planificador();

    return 0;
}
