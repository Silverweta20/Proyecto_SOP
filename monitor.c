#include <stdio.h>
#include <unistd.h>
#include <stdlib.h>
#include <time.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <string.h>
#include <signal.h>
#include <semaphore.h>
#include <errno.h>
#include <string.h>

#define FIFO_NAME "mediciones_fifo"
#define BUFFER_SIZE 100
#define N_ESTACIONES 3

typedef struct {
    char estacion[2];
    int humedad;
    int temperatura;
    int presion;
    char hora[9]; // formato HH:MM:SS
} Medicion;

typedef struct {
    int fd;
    int tamBuffer;
    Medicion *bufferEK;
    Medicion *bufferET;
    Medicion *bufferEU;
    // falta semaforo
} ArgRecolector;

typedef struct {
    FILE *archivo_consolidado;
    Medicion *buffer;
    int tamBuffer;
    // semaforo
} ArgConsumidor;

int main(int argc, char *argv[]) {
    if (argc != 5) {
        printf("Hacen falta de argumentos. Uso correcto:\n");
        printf("./monitor -b tamBuffer -p pipeNom\n");
        return 1;
    }

    FILE *file; // archivo donde se escribirá la info
    int tamBuffer;
    char *pipeNominal;

    // orden de los argumentos no importa
    for(int i = 1; i < argc; i += 2) {
        if (strcmp(argv[i], "-b") == 0) {
            tamBuffer = atoi(argv[i + 1]);
        } else if (strcmp(argv[i], "-p") == 0) {
            pipeNominal = argv[i + 1];
        }
    }

    if (tamBuffer <= 0) {
        printf("El tamaño del buffer debe ser mayor a cero\n");
        return 1;
    } else if (pipeNominal == NULL) {
        printf("Especifique un nombre de pipe válido.\n");
        return 1;
    }

    // debug
    printf("Buffer: %d\n", tamBuffer);
    printf("Pipe: %s\n", pipeNominal);

    // Crear el pipe nominal
    mkfifo(pipeNominal, 0666); // 0 = una wea del compilador, 6 = permisos para el propietario del archivo, 6 = permisos para el grupo del archivo, 6 = permisos para otros usuarios

    int fd = open(pipeNominal, O_RDONLY); // abrir el pipe para lectura

    file = fopen("mediciones.txt", "w"); // abrir el archivo para escribir
    if (file == NULL) {
        perror("Error al abrir el archivo");
        return 1;
    }

    Medicion *bufferEK = malloc(tamBuffer * sizeof(Medicion)); 
    Medicion *bufferET = malloc(tamBuffer * sizeof(Medicion)); 
    Medicion *bufferEU = malloc(tamBuffer * sizeof(Medicion)); 
    
    // Crear los hilos 
    pthread_t hilo_recolector;
    pthread_t hilo_consumidor[N_ESTACIONES];
    
    ArgRecolector argsRecolector;
    argsRecolector.fd = fd;
    argsRecolector.tamBuffer = tamBuffer;
    argsRecolector.bufferEK = bufferEK;
    argsRecolector.bufferET = bufferET; 
    argsRecolector.bufferEU = bufferEU;

    ArgConsumidor args_cons[N_ESTACIONES];
    args_cons[0].buffer = bufferEK;
    args_cons[1].buffer = bufferET;
    args_cons[2].buffer = bufferEU;

    pthread_create(&hilo_recolector, NULL, hiloRecolector, &argsRecolector) ;
    for (int i = 0; i < N_ESTACIONES; i++) {
        args_cons[i].archivo_consolidado = file;
        args_cons[i].tamBuffer = tamBuffer;
        pthread_create(&hilo_consumidor[i], NULL, hiloConsumidor, &args_cons[i]);
    }

    pthread_join(hilo_recolector, NULL);
    for (int i = 0; i < N_ESTACIONES; i++) {
        pthread_join(hilo_consumidor[i], NULL);
    }
    // Liberar recursos
    free(bufferEK);
    free(bufferET);
    free(bufferEU);
    fclose(file);
}

void *hiloRecolector(void *arg) {
    ArgRecolector * args = (ArgRecolector *)arg;
    char buffer[BUFFER_SIZE];
    int tamBuffer = args->tamBuffer;
    int tailEK = 0;
    int tailET = 0;
    int tailEU = 0;

    FILE * pipe = fdopen(args->fd, "r"); 
    while (fgets(buffer, BUFFER_SIZE, pipe) != NULL) {
        // parsear
        Medicion medicion;
        char *linea = buffer;
        char *token = strtok(linea,",");
        strncpy(medicion.estacion, token, 2);
        token = strtok(NULL, ",");
        medicion.humedad = atoi(token);
        token = strtok(NULL, ",");
        medicion.temperatura = atoi(token);
        token = strtok(NULL, ",");
        medicion.presion = atoi(token);
        char hora_str[9];
        token = strtok(NULL, ",");
        strncpy(medicion.hora, token, 8);
        medicion.hora[8] = '\0'; 

        if (strcmp(medicion.estacion, "EK") == 0) {
            if (tail < tamBuffer) {
                args->bufferEK[tailEK] = medicion;
                tailEK++;
            } else {
                // buffer lleno, espera hasta que se desocupe
            }
        } else if (strcmp(medicion.estacion, "ET") == 0) {
            if (tail < tamBuffer) {
                args->bufferET[tailET] = medicion;
                tailET++;
            } else {
                // buffer lleno, espera hasta que se desocupe
            }
        } else if (strcmp(medicion.estacion, "EU") == 0) {
            if (tail < tamBuffer) {
                args->bufferEU[tailEU] = medicion;
                tailEU++;
            } else {
                // buffer lleno, espera hasta que se desocupe
            }
        }
    }
    fclose(pipe);
}

void *hiloConsumidor(void *arg) {
    ArgConsumidor * args = (ArgConsumidor *)arg;
    char * buffer = args->buffer;
    int tamBuffer = args->tamBuffer;
    FILE * file = args->archivo_consolidado;
    int hora_anterior = -1;
    int head = 0;
    while (1) {
        // esperar a que el buffer tenga datos
        //seccion critica
        Medicion medicion = buffer[head];
        head = (head + 1) % tamBuffer; 

        //detectar datos faltantes
        if (hora_anterior != -1) {
            if (atoi(strtok(buffer[i])) -  hora_anterior >=2 ){
                printf("Alerta: La estación %s ha dejado de enviar datos por más de 2 horas. Revisar sensor.\n", buffer[i].estacion);
        } 
        hora_anterior = atoi(strtok(medicion.hora, ":"));

        // seccion critica, escribir en el archivo
        fprintf(file, "%s,%d,%d,%d,%s\n", buffer[i].estacion, buffer[i].humedad, buffer[i].temperatura, buffer[i].presion, buffer[i].hora);
    }
}
