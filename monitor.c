// monitor.c
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <pthread.h>
#include <semaphore.h>
#include <errno.h>
#include <ctype.h>

#define BUFFER_LINE 256
#define N_ESTACIONES 3

typedef struct {
    char estacion[3];
    int humedad;
    int rocio;
    int presion;
    char hora[9];
} Medicion;

typedef struct {
    Medicion *buffers[N_ESTACIONES];
    int tamBuffer;
    int head[N_ESTACIONES];
    int tail[N_ESTACIONES];
    sem_t empty[N_ESTACIONES];
    sem_t full[N_ESTACIONES];
    sem_t mutex[N_ESTACIONES];
    int fd_pipe;
    FILE *archivo_consolidado;
    volatile int running;

    pthread_mutex_t file_mutex;
    pthread_mutex_t stats_mutex;

    double suma_h;
    double suma_r;
    double suma_p;
    long total_registros;
} Shared;

typedef struct {
    Shared *s;
    int idx;
} ConsArg;

static void trim(char *s) {
    if (!s) return;

    char *start = s;
    while (*start && isspace((unsigned char)*start)) start++;

    char *end = start + strlen(start);
    while (end > start && isspace((unsigned char)end[-1])) end--;

    memmove(s, start, (size_t)(end - start));
    s[end - start] = '\0';
}

static int estacion_index(const char *code) {
    if (strcmp(code, "EK") == 0) return 0;
    if (strcmp(code, "ET") == 0) return 1;
    if (strcmp(code, "EU") == 0) return 2;
    return -1;
}

static int parse_int_strict(const char *s, int *out) {
    char *end = NULL;
    long v;

    if (!s || !out) return 0;

    errno = 0;
    v = strtol(s, &end, 10);
    if (errno != 0 || end == s) return 0;

    while (*end && isspace((unsigned char)*end)) end++;
    if (*end != '\0') return 0;

    *out = (int)v;
    return 1;
}

static int parse_linea(const char *raw, Medicion *m) {
    char line[BUFFER_LINE];
    char *tokens[5];
    int count = 0;

    if (!raw || !m) return 0;

    strncpy(line, raw, sizeof(line) - 1);
    line[sizeof(line) - 1] = '\0';
    trim(line);

    if (line[0] == '\0') return 0;

    char *tok = strtok(line, ",");
    while (tok != NULL && count < 5) {
        trim(tok);
        tokens[count++] = tok;
        tok = strtok(NULL, ",");
    }

    if (count != 5 || tok != NULL) return 0;

    memset(m, 0, sizeof(*m));

    strncpy(m->estacion, tokens[0], 2);
    m->estacion[2] = '\0';
    trim(m->estacion);

    if (strlen(m->estacion) != 2) return 0;

    if (!parse_int_strict(tokens[1], &m->humedad)) return 0;
    if (!parse_int_strict(tokens[2], &m->rocio)) return 0;
    if (!parse_int_strict(tokens[3], &m->presion)) return 0;

    strncpy(m->hora, tokens[4], 8);
    m->hora[8] = '\0';
    trim(m->hora);

    if (strlen(m->hora) != 8) return 0;

    return 1;
}

static int hora_a_entero(const char *hora) {
    int hh = -1, mm = -1, ss = -1;
    if (!hora) return -1;

    if (sscanf(hora, "%2d:%2d:%2d", &hh, &mm, &ss) != 3) return -1;
    if (hh < 0 || hh > 23 || mm < 0 || mm > 59 || ss < 0 || ss > 59) return -1;

    return hh;
}

// gap en horas observadas entre dos lecturas consecutivas.
// Ej: 08 -> 11 => gap 3, hay 2 horas sin datos (09 y 10).
static int gap_horas(int anterior, int actual) {
    int diff = actual - anterior;
    if (diff < 0) diff += 24;
    return diff;
}

static int round_int(double x) {
    return (int)(x >= 0.0 ? x + 0.5 : x - 0.5);
}

static const char *categorizar_promedio(double h, double r, double p) {
    int humedad = round_int(h);
    int rocio = round_int(r);
    int presion = round_int(p);

    if (humedad > 90 && rocio > 9 && presion < 750) {
        return "Lluvioso";
    }

    // OJO: en la captura aparece "751" sin símbolo.
    // Si tu PDF dice otra cosa, cambia esta condición aquí.
    if (humedad >= 80 && humedad <= 95 && rocio > 8 && presion == 751) {
        return "Nublado";
    }

    if (humedad < 80 && rocio >= 5 && rocio <= 8 && presion > 754) {
        return "Fresco";
    }

    return "Sin categoría";
}

static void *hiloRecolector(void *arg) {
    Shared *s = (Shared *)arg;
    char linea[BUFFER_LINE];

    FILE *pipef = fdopen(s->fd_pipe, "r");
    if (!pipef) {
        perror("fdopen pipe");
        s->running = 0;
        return NULL;
    }

    while (fgets(linea, sizeof(linea), pipef) != NULL) {
        Medicion m;

        if (!parse_linea(linea, &m)) {
            fprintf(stderr, "monitor: línea inválida, se ignora: %s", linea);
            continue;
        }

        int idx = estacion_index(m.estacion);
        if (idx < 0) {
            fprintf(stderr, "monitor: estación desconocida '%s' (se ignora)\n", m.estacion);
            continue;
        }

        while (sem_wait(&s->empty[idx]) == -1 && errno == EINTR) {}
        while (sem_wait(&s->mutex[idx]) == -1 && errno == EINTR) {}

        int pos = s->tail[idx];
        s->buffers[idx][pos] = m;
        s->tail[idx] = (pos + 1) % s->tamBuffer;

        sem_post(&s->mutex[idx]);
        sem_post(&s->full[idx]);
    }

    s->running = 0;

    // Despertar consumidores
    for (int i = 0; i < N_ESTACIONES; i++) {
        sem_post(&s->full[i]);
    }

    fclose(pipef);
    return NULL;
}

static void *hiloConsumidor(void *arg) {
    ConsArg *carg = (ConsArg *)arg;
    Shared *s = carg->s;
    int idx = carg->idx;

    int last_hour = -1;
    int have_last_hour = 0;

    while (1) {
        while (sem_wait(&s->full[idx]) == -1 && errno == EINTR) {}
        while (sem_wait(&s->mutex[idx]) == -1 && errno == EINTR) {}

        int head = s->head[idx];
        int tail = s->tail[idx];

        if (head == tail && s->running == 0) {
            sem_post(&s->mutex[idx]);
            break;
        }

        if (head != tail) {
            Medicion m = s->buffers[idx][head];
            s->head[idx] = (head + 1) % s->tamBuffer;

            sem_post(&s->mutex[idx]);
            sem_post(&s->empty[idx]);

            // Escribir en CSV consolidado
            pthread_mutex_lock(&s->file_mutex);
            fprintf(s->archivo_consolidado, "%s,%s,%d,%d,%d\n",
                    m.estacion, m.hora, m.humedad, m.rocio, m.presion);
            fflush(s->archivo_consolidado);
            pthread_mutex_unlock(&s->file_mutex);

            // Acumular promedios
            pthread_mutex_lock(&s->stats_mutex);
            s->suma_h += m.humedad;
            s->suma_r += m.rocio;
            s->suma_p += m.presion;
            s->total_registros++;
            pthread_mutex_unlock(&s->stats_mutex);

            // Alarma por 2 o más horas consecutivas sin datos
            int hora = hora_a_entero(m.hora);
            if (hora >= 0) {
                if (have_last_hour) {
                    int gap = gap_horas(last_hour, hora);
                    if (gap >= 3) {
                        printf("ALARMA: la estación %s tuvo %d horas consecutivas sin datos.\n",
                               m.estacion, gap - 1);
                        fflush(stdout);
                    }
                }
                last_hour = hora;
                have_last_hour = 1;
            }
        } else {
            sem_post(&s->mutex[idx]);
        }
    }

    return NULL;
}

static void usage(const char *prog) {
    fprintf(stderr, "Uso: %s -b tamBuffer -p pipeNom\n", prog);
}

int main(int argc, char *argv[]) {
    int tamBuffer = 0;
    char *pipeNom = NULL;

    if (argc < 5) {
        usage(argv[0]);
        return 1;
    }

    // Flags en cualquier orden
    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "-b") == 0) {
            if (i + 1 >= argc) {
                usage(argv[0]);
                return 1;
            }
            if (!parse_int_strict(argv[++i], &tamBuffer) || tamBuffer <= 0) {
                fprintf(stderr, "tamBuffer debe ser > 0\n");
                return 1;
            }
        } else if (strcmp(argv[i], "-p") == 0) {
            if (i + 1 >= argc) {
                usage(argv[0]);
                return 1;
            }
            pipeNom = argv[++i];
        } else {
            fprintf(stderr, "Flag desconocida: %s\n", argv[i]);
            usage(argv[0]);
            return 1;
        }
    }

    if (tamBuffer <= 0 || !pipeNom) {
        usage(argv[0]);
        return 1;
    }

    printf("Monitor: tamBuffer=%d pipe=%s\n", tamBuffer, pipeNom);

    if (mkfifo(pipeNom, 0666) < 0 && errno != EEXIST) {
        perror("mkfifo");
        return 1;
    }

    int fd = open(pipeNom, O_RDONLY);
    if (fd < 0) {
        perror("open pipe para lectura");
        return 1;
    }

    FILE *file = fopen("medicionesConsolidadas.csv", "w");
    if (!file) {
        perror("fopen medicionesConsolidadas.csv");
        close(fd);
        return 1;
    }

    Shared s;
    memset(&s, 0, sizeof(s));
    s.tamBuffer = tamBuffer;
    s.fd_pipe = fd;
    s.archivo_consolidado = file;
    s.running = 1;

    pthread_mutex_init(&s.file_mutex, NULL);
    pthread_mutex_init(&s.stats_mutex, NULL);

    for (int i = 0; i < N_ESTACIONES; i++) {
        s.buffers[i] = malloc((size_t)tamBuffer * sizeof(Medicion));
        if (!s.buffers[i]) {
            perror("malloc buffer estacion");
            for (int j = 0; j < i; j++) free(s.buffers[j]);
            fclose(file);
            close(fd);
            pthread_mutex_destroy(&s.file_mutex);
            pthread_mutex_destroy(&s.stats_mutex);
            return 1;
        }

        s.head[i] = 0;
        s.tail[i] = 0;
        sem_init(&s.empty[i], 0, tamBuffer);
        sem_init(&s.full[i], 0, 0);
        sem_init(&s.mutex[i], 0, 1);
    }

    pthread_t thr_recolector;
    pthread_t thr_consumidor[N_ESTACIONES];
    ConsArg carg[N_ESTACIONES];
    int consumidor_creado[N_ESTACIONES] = {0, 0, 0};

    if (pthread_create(&thr_recolector, NULL, hiloRecolector, &s) != 0) {
        perror("pthread_create recolector");
        for (int i = 0; i < N_ESTACIONES; i++) {
            sem_destroy(&s.empty[i]);
            sem_destroy(&s.full[i]);
            sem_destroy(&s.mutex[i]);
            free(s.buffers[i]);
        }
        fclose(file);
        close(fd);
        pthread_mutex_destroy(&s.file_mutex);
        pthread_mutex_destroy(&s.stats_mutex);
        return 1;
    }

    for (int i = 0; i < N_ESTACIONES; i++) {
        carg[i].s = &s;
        carg[i].idx = i;
        if (pthread_create(&thr_consumidor[i], NULL, hiloConsumidor, &carg[i]) != 0) {
            perror("pthread_create consumidor");
        } else {
            consumidor_creado[i] = 1;
        }
    }

    pthread_join(thr_recolector, NULL);

    // Asegurar salida de consumidores
    s.running = 0;
    for (int i = 0; i < N_ESTACIONES; i++) {
        sem_post(&s.full[i]);
    }

    for (int i = 0; i < N_ESTACIONES; i++) {
        if (consumidor_creado[i]) {
            pthread_join(thr_consumidor[i], NULL);
        }
    }

    // Reporte final
    printf("\n=== Reporte Meteorológico Final ===\n");
    if (s.total_registros > 0) {
        double prom_h = s.suma_h / (double)s.total_registros;
        double prom_r = s.suma_r / (double)s.total_registros;
        double prom_p = s.suma_p / (double)s.total_registros;
        const char *cat = categorizar_promedio(prom_h, prom_r, prom_p);

        printf("Registros consolidados: %ld\n", s.total_registros);
        printf("Promedios -> Humedad: %.2f | Rocío: %.2f | Presión: %.2f\n",
               prom_h, prom_r, prom_p);
        printf("Categoría Meteorológica Bogotá: \"%s\"\n", cat);
    } else {
        printf("No se recibieron registros válidos.\n");
        printf("Categoría Meteorológica Bogotá: \"Sin datos\"\n");
    }

    // Cleanup
    for (int i = 0; i < N_ESTACIONES; i++) {
        sem_destroy(&s.empty[i]);
        sem_destroy(&s.full[i]);
        sem_destroy(&s.mutex[i]);
        free(s.buffers[i]);
    }

    pthread_mutex_destroy(&s.file_mutex);
    pthread_mutex_destroy(&s.stats_mutex);

    fclose(file);

    printf("Monitor: finalizado correctamente.\n");
    return 0;
}
