#include <stdio.h>
#include <unistd.h>
#include <stdlib.h>
#include <time.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <string.h>
#include <signal.h>
#include <errno.h>
#include <string.h>

#define FIFO_NAME "mediciones_fifo"
#define BUFFER_SIZE 100

int main(int argc, char *argv[]) {
    if (argc != 7) {
        printf("Hacen falta de argumentos. Uso correcto:\n");
        printf("./agenteM -f nombreArchivo -t tiempo -p pipeNom\n");
        return 1;
    }

    char *nombreArchivo;
    int tiempo;
    char *pipeNominal;
    FILE *archivo;

    // orden de los argumentos no importa
    for(int i = 1; i < argc; i += 2) {
        if (strcmp(argv[i], "-f") == 0) {
            nombreArchivo = argv[i + 1];
        } else if (strcmp(argv[i], "-t") == 0) {
            tiempo = atoi(argv[i + 1]);
        } else if (strcmp(argv[i], "-p") == 0) {
            pipeNominal = argv[i + 1];
        }
    }


    archivo = fopen(nombreArchivo, "r");

    if (archivo == NULL) {
        perror("Error al abrir el archivo");
        return 1;
    }

    // debug
    printf("Archivo: %s\n", nombreArchivo);
    printf("Tiempo: %d\n", tiempo);
    printf("Pipe: %s\n", pipeNominal);

    /*
    -f flag o bandera que indica que a continuación se da el parámetro nombreArchivo.
    
    nombreArchivo cadena de caracteres que identifica el nombre del fichero que tiene
    las medidas de los sensores
    Ej.

    EK,90,9,750,08:00:00
    Estacion Kennedy, humedad, rocio, presion, hora de medición

    -t flag o bandera que indica que a continuación se da el parámetro tiempo.

     tiempo indica el tiempo en segundos que debe esperar para leer la siguiente línea del
    archivo de sensores.
    
    -p flag o bandera que indica que a continuación se da el pipeRecibe

    pipeNominal nombre de pipe por el cual los agentes envían información al Control de
    Categorización (sistema monitor). Es el mismo pipe que recibe el Control de
    Categorización en el momento de su invocación.
    */

    char lin[50];
    int pip = open(pipeNominal, O_WRONLY); // abrir el pipe
    char args[5][20]; // ptlw con hacer los strings asi
    char estacion[20];

    while (fgets(lin, sizeof(lin), archivo) != NULL) {
        // lin tiene la linea completa ---------------------------------------------------
        int cont = 0;
        // si identifica . la lectura acaba ---------------------------------------------------
        if (lin[0] == '.') {
            fprintf(stderr, "fin de la lectura.\n");
            break;
        }

        // guarda cada campo en args ---------------------------------------------------
        char *token = strtok(lin, ",");
        
        while (token != NULL) {
            //printf("%s\n", token);
            strcpy(args[cont], token);
            cont++;
            token = strtok(NULL, ",");
        }

        // Verificacion de los campos ---------------------------------------------------
        if (cont != 5 && strcmp(args[0], ".") == 1) {
            fprintf(stderr, "Error: Línea con formato incorrecto: %s\n", lin);
            continue; // saltar a la siguiente línea
        }


        // tiempo de espera que requieren
        sleep(tiempo);
    }

    printf("Fin de Lectura de Sensores de la Estación %s\n", args[0]);

}