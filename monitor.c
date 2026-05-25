// monitor.c
// Monitor que recibe líneas CSV por un pipe nominal, las coloca en buffers
// por estación y tres consumidores las escriben en un archivo consolidado.

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <pthread.h>
#include <semaphore.h>
#include <errno.h>

#define BUFFER_LINE 256
#define N_ESTACIONES 3

typedef struct {
    char estacion[3];    // "EK", "ET", "EU" + '\0'
    int humedad;
    int temperatura;
    int presion;
    char hora[9];        // "HH:MM:SS" + '\0'
} Medicion;

typedef struct {
    Medicion *buffers[N_ESTACIONES]; // buffers circulares por estación
    int tamBuffer;
    int head[N_ESTACIONES];
    int tail[N_ESTACIONES];
    sem_t empty[N_ESTACIONES];
    sem_t full[N_ESTACIONES];
    sem_t mutex[N_ESTACIONES];
    int fd_pipe; // descriptor de lectura del pipe nominal
    FILE *archivo_consolidado;
    volatile int running; // 1 mientras el recolector puede producir
} Shared;

int estacion_index(const char *code) {
    if (strncmp(code, "EK", 2) == 0) return 0;
    if (strncmp(code, "ET", 2) == 0) return 1;
    if (strncmp(code, "EU", 2) == 0) return 2;
    return -1;
}

// Parse simple de una linea CSV en una Medicion.
// Retorna 0 si parse correcto, -1 si fallo.
int parse_linea(const char *linea, Medicion *m) {
    char tmp[BUFFER_LINE];
    strncpy(tmp, linea, sizeof(tmp)-1);
    tmp[sizeof(tmp)-1] = '\0';

    char *tok = strtok(tmp, ",");
    if (!tok) return -1;
    // estacion (puede tener espacios)
    char estacion_trim[3] = {0};
    // copiar los primeros 2 caracteres no espacios
    int j = 0;
    for (int i = 0; tok[i] != '\0' && j < 2; i++) {
        if (tok[i] != ' ' && tok[i] != '\t' && tok[i] != '\r' && tok[i] != '\n') {
            estacion_trim[j++] = tok[i];
        }
    }
    estacion_trim[2] = '\0';
    strncpy(m->estacion, estacion_trim, 3);

    tok = strtok(NULL, ",");
    if (!tok) return -1;
    m->humedad = atoi(tok);

    tok = strtok(NULL, ",");
    if (!tok) return -1;
    m->temperatura = atoi(tok);

    tok = strtok(NULL, ",");
    if (!tok) return -1;
    m->presion = atoi(tok);

    tok = strtok(NULL, ",");
    if (!tok) return -1;
    // copiar hora hasta 8 chars
    strncpy(m->hora, tok, 8);
    m->hora[8] = '\0';

    return 0;
}

// Hilo recolector (productor): lee del pipe y produce en buffers
void *hiloRecolector(void *arg) {
    Shared *s = (Shared *)arg;
    char linea[BUFFER_LINE];

    FILE *pipef = fdopen(s->fd_pipe, "r");
    if (!pipef) {
        perror("fdopen pipe");
        s->running = 0;
        return NULL;
    }

    while (fgets(linea, sizeof(linea), pipef) != NULL) {
        // Normalizar final de linea
        size_t len = strlen(linea);
        while (len > 0 && (linea[len-1] == '\n' || linea[len-1] == '\r')) {
            linea[--len] = '\0';
        }

        // Saltar lineas vacías
        if (len == 0) continue;

        // Parsear medicion
        Medicion m;
        if (parse_linea(linea, &m) != 0) {
            fprintf(stderr, "monitor: línea con formato inválido: '%s' (se ignora)\n", linea);
            continue;
        }

        int idx = estacion_index(m.estacion);
        if (idx < 0) {
            fprintf(stderr, "monitor: estacion desconocida '%s' (se ignora)\n", m.estacion);
            continue;
        }

        // productor: esperar hueco
        sem_wait(&s->empty[idx]);
        sem_wait(&s->mutex[idx]);

        int pos = s->tail[idx];
        s->buffers[idx][pos] = m;
        s->tail[idx] = (pos + 1) % s->tamBuffer;

        sem_post(&s->mutex[idx]);
        sem_post(&s->full[idx]);
    }

    // EOF o error: marcar que no habrá más producción
    s->running = 0;

    // Despertar consumidores en caso de que estén bloqueados esperando 'full'
    for (int i = 0; i < N_ESTACIONES; i++) {
        sem_post(&s->full[i]);
    }

    // cerrar el FILE pero no el fd (fdopen lo cierra al fclose)
    fclose(pipef);
    return NULL;
}

typedef struct {
    Shared *s;
    int idx;
} ConsArg;

// Hilo consumidor: consume del buffer idx y escribe en archivo consolidado
void *hiloConsumidor(void *arg) {
    ConsArg *carg = (ConsArg *)arg;
    Shared *s = carg->s;
    int idx = carg->idx;
    FILE *file = s->archivo_consolidado;

    while (1) {
        sem_wait(&s->full[idx]);

        sem_wait(&s->mutex[idx]);
        int head = s->head[idx];
        int tail = s->tail[idx];

        // Si buffer vacío y ya no se producirá nada -> salir
        if (head == tail && s->running == 0) {
            sem_post(&s->mutex[idx]);
            // No repostear full: simplemente salimos
            break;
        }

        // Si hay dato, consumirlo
        if (head != tail) {
            Medicion m = s->buffers[idx][head];
            s->head[idx] = (head + 1) % s->tamBuffer;

            sem_post(&s->mutex[idx]);
            sem_post(&s->empty[idx]);

            // Escribir en archivo consolidado
            fprintf(file, "%s,%d,%d,%d,%s\n", m.estacion, m.humedad, m.temperatura, m.presion, m.hora);
            fflush(file);
        } else {
            // Puede ocurrir que se haya posteado full para despertar al consumidor
            // pero realmente no hay datos; soltamos mutex y continuamos (se volverá a comprobar la condición)
            sem_post(&s->mutex[idx]);
        }
    }

    return NULL;
}

int main(int argc, char *argv[]) {
    if (argc != 5) {
        fprintf(stderr, "Uso: %s -b tamBuffer -p pipeNom\n", argv[0]);
        return 1;
    }

    int tamBuffer = 0;
    char *pipeNom = NULL;
    for (int i = 1; i < argc; i += 2) {
        if (strcmp(argv[i], "-b") == 0) tamBuffer = atoi(argv[i+1]);
        else if (strcmp(argv[i], "-p") == 0) pipeNom = argv[i+1];
        else {
            fprintf(stderr, "Flag desconocida: %s\n", argv[i]);
            return 1;
        }
    }

    if (tamBuffer <= 0) {
        fprintf(stderr, "tamBuffer debe ser > 0\n");
        return 1;
    }
    if (!pipeNom) {
        fprintf(stderr, "Debe especificar -p pipeNom\n");
        return 1;
    }

    printf("Monitor: tamBuffer=%d pipe=%s\n", tamBuffer, pipeNom);

    // Crear FIFO si no existe (ignorar error EEXIST)
    if (mkfifo(pipeNom, 0666) < 0 && errno != EEXIST) {
        perror("mkfifo");
        return 1;
    }

    // Abrir pipe para lectura (bloqueante hasta que haya un escritor)
    int fd = open(pipeNom, O_RDONLY);
    if (fd < 0) {
        perror("open pipe para lectura");
        return 1;
    }

    FILE *file = fopen("mediciones.txt", "w");
    if (!file) {
        perror("fopen mediciones.txt");
        close(fd);
        return 1;
    }

    Shared s;
    s.tamBuffer = tamBuffer;
    s.fd_pipe = fd;
    s.archivo_consolidado = file;
    s.running = 1;

    // Reservar memoria para los buffers
    for (int i = 0; i < N_ESTACIONES; i++) {
        s.buffers[i] = malloc(tamBuffer * sizeof(Medicion));
        if (!s.buffers[i]) {
            perror("malloc buffer estacion");
            // liberar los que se hayan reservado
            for (int j = 0; j < i; j++) free(s.buffers[j]);
            fclose(file);
            close(fd);
            return 1;
        }
        s.head[i] = 0;
        s.tail[i] = 0;
        sem_init(&s.empty[i], 0, tamBuffer);
        sem_init(&s.full[i], 0, 0);
        sem_init(&s.mutex[i], 0, 1);
    }

    // Crear hilos
    pthread_t thr_recolector;
    pthread_t thr_consumidor[N_ESTACIONES];
    ConsArg carg[N_ESTACIONES];

    if (pthread_create(&thr_recolector, NULL, hiloRecolector, &s) != 0) {
        perror("pthread_create recolector");
        // cleanup
        for (int i = 0; i < N_ESTACIONES; i++) {
            sem_destroy(&s.empty[i]);
            sem_destroy(&s.full[i]);
            sem_destroy(&s.mutex[i]);
            free(s.buffers[i]);
        }
        fclose(file);
        close(fd);
        return 1;
    }

    for (int i = 0; i < N_ESTACIONES; i++) {
        carg[i].s = &s;
        carg[i].idx = i;
        if (pthread_create(&thr_consumidor[i], NULL, hiloConsumidor, &carg[i]) != 0) {
            perror("pthread_create consumidor");
            // no intento join/cleanup fino que termine en buen estado para simplicidad
        }
    }

    // Esperar al recolector
    pthread_join(thr_recolector, NULL);

    // Asegurarse de que running=0 y despertar a consumidores
    s.running = 0;
    for (int i = 0; i < N_ESTACIONES; i++) {
        sem_post(&s.full[i]);
    }

    // Esperar a consumidores
    for (int i = 0; i < N_ESTACIONES; i++) {
        pthread_join(thr_consumidor[i], NULL);
    }

    // Cleanup
    for (int i = 0; i < N_ESTACIONES; i++) {
        sem_destroy(&s.empty[i]);
        sem_destroy(&s.full[i]);
        sem_destroy(&s.mutex[i]);
        free(s.buffers[i]);
    }

    fclose(file);
    close(fd);

    printf("Monitor: finalizado correctamente.\n");
    return 0;
}
