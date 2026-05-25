// agenteMediciones.c
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <string.h>
#include <errno.h>
#include <ctype.h>

#define BUFFER_LINE 256

#define HUM_MIN 77
#define HUM_MAX 100
#define PRES_MIN 740
#define PRES_MAX 760
#define ROCIO_MIN 3
#define ROCIO_MAX 12

typedef struct {
    char estacion[3];
    int humedad;
    int rocio;
    int presion;
    char hora[9];
} Medicion;

static void trim(char *s) {
    if (!s) return;

    char *start = s;
    while (*start && isspace((unsigned char)*start)) start++;

    char *end = start + strlen(start);
    while (end > start && isspace((unsigned char)end[-1])) end--;

    memmove(s, start, (size_t)(end - start));
    s[end - start] = '\0';
}

static void to_upper_str(char *s) {
    for (; *s; ++s) *s = (char)toupper((unsigned char)*s);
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

static int write_all(int fd, const char *buf, size_t len) {
    while (len > 0) {
        ssize_t n = write(fd, buf, len);
        if (n < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        buf += n;
        len -= (size_t)n;
    }
    return 0;
}

static int rango_aceptable(const Medicion *m) {
    return (m->humedad >= HUM_MIN && m->humedad <= HUM_MAX) &&
           (m->rocio   >= ROCIO_MIN && m->rocio   <= ROCIO_MAX) &&
           (m->presion >= PRES_MIN && m->presion <= PRES_MAX);
}

/*
 * Retorna:
 *   1 -> línea válida con medición
 *   0 -> línea inválida
 *   2 -> línea con "." (fin de archivo)
 */
static int parse_linea(const char *raw, Medicion *m) {
    char line[BUFFER_LINE];
    char *tokens[5];
    int count = 0;

    if (!raw || !m) return 0;

    strncpy(line, raw, sizeof(line) - 1);
    line[sizeof(line) - 1] = '\0';
    trim(line);

    if (line[0] == '\0') return 0;
    if (strcmp(line, ".") == 0) return 2;

    char *tok = strtok(line, ",");
    while (tok != NULL && count < 5) {
        trim(tok);
        tokens[count++] = tok;
        tok = strtok(NULL, ",");
    }

    if (count != 5 || tok != NULL) return 0;

    // Estación
    memset(m, 0, sizeof(*m));
    strncpy(m->estacion, tokens[0], 2);
    m->estacion[2] = '\0';
    trim(m->estacion);
    to_upper_str(m->estacion);

    if (strlen(m->estacion) != 2) return 0;

    // Campos numéricos
    if (!parse_int_strict(tokens[1], &m->humedad)) return 0;
    if (!parse_int_strict(tokens[2], &m->rocio)) return 0;
    if (!parse_int_strict(tokens[3], &m->presion)) return 0;

    // Hora
    strncpy(m->hora, tokens[4], 8);
    m->hora[8] = '\0';
    trim(m->hora);

    if (strlen(m->hora) != 8) return 0;

    return 1;
}

static void usage(const char *prog) {
    fprintf(stderr, "Uso: %s -f nombreArchivo -t tiempo -p pipeNom\n", prog);
}

int main(int argc, char *argv[]) {
    char *nombreArchivo = NULL;
    char *pipeNominal = NULL;
    int tiempo = -1;

    if (argc < 7) {
        usage(argv[0]);
        return 1;
    }

    // Flags en cualquier orden
    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "-f") == 0) {
            if (i + 1 >= argc) {
                usage(argv[0]);
                return 1;
            }
            nombreArchivo = argv[++i];
        } else if (strcmp(argv[i], "-t") == 0) {
            if (i + 1 >= argc) {
                usage(argv[0]);
                return 1;
            }
            if (!parse_int_strict(argv[++i], &tiempo) || tiempo < 0) {
                fprintf(stderr, "Tiempo inválido.\n");
                return 1;
            }
        } else if (strcmp(argv[i], "-p") == 0) {
            if (i + 1 >= argc) {
                usage(argv[0]);
                return 1;
            }
            pipeNominal = argv[++i];
        } else {
            fprintf(stderr, "Flag desconocida: %s\n", argv[i]);
            usage(argv[0]);
            return 1;
        }
    }

    if (!nombreArchivo || !pipeNominal || tiempo < 0) {
        usage(argv[0]);
        return 1;
    }

    FILE *archivo = fopen(nombreArchivo, "r");
    if (!archivo) {
        perror("Error al abrir archivo de medidas");
        return 1;
    }

    // Espera a que exista el pipe nominal
    int pip_fd = -1;
    while ((pip_fd = open(pipeNominal, O_WRONLY)) < 0) {
        if (errno == ENOENT) {
            fprintf(stderr, "Pipe '%s' no existe todavía. Esperando...\n", pipeNominal);
        } else {
            fprintf(stderr, "Error abriendo pipe: %s\n", strerror(errno));
        }
        sleep(1);
    }

    char linea[BUFFER_LINE];
    char estacionMensaje[3] = "??";
    int estacionDefinida = 0;

    while (fgets(linea, sizeof(linea), archivo) != NULL) {
        Medicion m;
        int es_fin = 0;
        int estado = parse_linea(linea, &m);

        if (estado == 2) {
            // Espera adicional y termina
            sleep(tiempo);
            printf("Fin de Lectura de Sensores de la Estación %s!!!\n", estacionMensaje);
            fflush(stdout);
            break;
        }

        if (estado == 0) {
            fprintf(stderr, "Agente: línea inválida, se ignora: %s", linea);
            sleep(tiempo);
            continue;
        }

        if (!estacionDefinida) {
            strncpy(estacionMensaje, m.estacion, 2);
            estacionMensaje[2] = '\0';
            estacionDefinida = 1;
        }

        if (rango_aceptable(&m)) {
            char out[BUFFER_LINE];
            int n = snprintf(out, sizeof(out), "%s,%d,%d,%d,%s\n",
                             m.estacion, m.humedad, m.rocio, m.presion, m.hora);
            if (n < 0 || n >= (int)sizeof(out)) {
                fprintf(stderr, "Agente: error formateando la salida.\n");
                close(pip_fd);
                fclose(archivo);
                return 1;
            }

            if (write_all(pip_fd, out, strlen(out)) < 0) {
                perror("Error escribiendo en pipe");
                close(pip_fd);
                fclose(archivo);
                return 1;
            }
        } else {
            fprintf(stderr,
                    "Agente: lectura rechazada por fuera de rango: %s,%d,%d,%d,%s\n",
                    m.estacion, m.humedad, m.rocio, m.presion, m.hora);
        }

        sleep(tiempo);
    }

    close(pip_fd);
    fclose(archivo);
    return 0;
}
