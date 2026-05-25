// agenteMediciones.c
#include <stdio.h>
#include <unistd.h>
#include <stdlib.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <string.h>
#include <errno.h>

#define BUFFER_LINE 256

int main(int argc, char *argv[]) {
    if (argc != 7) {
        fprintf(stderr, "Uso: %s -f nombreArchivo -t tiempo -p pipeNom\n", argv[0]);
        return 1;
    }

    char *nombreArchivo = NULL;
    int tiempo = 1;
    char *pipeNominal = NULL;

    // leer flags (orden no importa)
    for (int i = 1; i < argc; i += 2) {
        if (strcmp(argv[i], "-f") == 0) nombreArchivo = argv[i+1];
        else if (strcmp(argv[i], "-t") == 0) tiempo = atoi(argv[i+1]);
        else if (strcmp(argv[i], "-p") == 0) pipeNominal = argv[i+1];
        else {
            fprintf(stderr, "Flag desconocida: %s\n", argv[i]);
            return 1;
        }
    }

    if (!nombreArchivo || !pipeNominal) {
        fprintf(stderr, "Faltan parámetros. Uso: %s -f nombreArchivo -t tiempo -p pipeNom\n", argv[0]);
        return 1;
    }

    FILE *archivo = fopen(nombreArchivo, "r");
    if (!archivo) {
        perror("Error al abrir archivo de medidas");
        return 1;
    }

    // Abrir pipe de escritura. Si el lector (monitor) no está aún, reintentar.
    int pip_fd;
    int max_retries = 30; // por ejemplo, reintentar hasta 30 segundos
    int attempts = 0;
    while ((pip_fd = open(pipeNominal, O_WRONLY)) < 0) {
        if (errno == ENOENT) {
            // pipe no existe aún
            fprintf(stderr, "Pipe '%s' no existe todavía. Esperando...\n", pipeNominal);
        } else {
            fprintf(stderr, "open pipe error: %s. Reintentando...\n", strerror(errno));
        }
        attempts++;
        if (attempts >= max_retries) {
            fprintf(stderr, "No se pudo abrir el pipe '%s' después de %d intentos.\n", pipeNominal, attempts);
            fclose(archivo);
            return 1;
        }
        sleep(1);
    }

    // Enviar líneas del csv al pipe
    char linea[BUFFER_LINE];
    while (fgets(linea, sizeof(linea), archivo) != NULL) {
        // quitar '\r' o '\n' al final para normalizar
        size_t len = strlen(linea);
        while (len > 0 && (linea[len-1] == '\n' || linea[len-1] == '\r')) {
            linea[--len] = '\0';
        }

        // si la línea empieza por '.' (fin), no la enviamos y terminamos
        if (len > 0 && linea[0] == '.' && (len == 1)) {
            fprintf(stderr, "Agente: fin de fichero ('.') detectado. Cerrando pipe.\n");
            break;
        }

        // agregar newline al enviar (monitor espera líneas con '\n')
        char outline[BUFFER_LINE + 2];
        snprintf(outline, sizeof(outline), "%s\n", linea);
        ssize_t to_write = strlen(outline);
        ssize_t written = 0;
        while (written < to_write) {
            ssize_t w = write(pip_fd, outline + written, to_write - written);
            if (w < 0) {
                if (errno == EINTR) continue;
                perror("Error escribiendo en pipe");
                close(pip_fd);
                fclose(archivo);
                return 1;
            }
            written += w;
        }

        // esperar el tiempo solicitado antes de la siguiente línea
        sleep(tiempo);
    }

    // cerrar y limpiar
    close(pip_fd);
    fclose(archivo);

    return 0;
}
