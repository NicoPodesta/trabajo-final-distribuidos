# Trabajo Final — Sistemas Distribuidos I (75.74 / TA050)

Sistema distribuido tolerante a fallas para el análisis de artículos de Wikipedia (consultas Q1 a Q5).

La arquitectura, las decisiones de diseño y los mecanismos de tolerancia a fallas están documentados en [Informe.md](Informe.md).

## Requisitos

- Docker y Docker Compose
- `make`
- `python3` (opcional, para los scripts de verificación, simulación de fallas y performance)

## Datos de entrada y salida

- **Entrada:** archivos `.parquet` de cada cliente en `input/client_N/` (`client_0`, `client_1`, `client_2`).
- **Salida:** resultados CSV e imágenes descargadas de Q2 generados en `output/client_N/`.

## Cómo ejecutar el sistema

### 1. Elegir un escenario (`make switch`)

Desde `golang/` se puede generar `docker-compose.yaml` eligiendo uno de los cuatro escenarios predefinidos:

```bash
cd golang
make switch
```

Escenarios disponibles:

1. **Mínimo:** 1 cliente y 1 réplica por servicio.
2. **Escalado (1 cliente):** 1 cliente y 3 réplicas por etapa del pipeline.
3. **Multicliente (2 clientes):** 2 clientes concurrentes y 3 réplicas por etapa.
4. **Evaluación completo (3 clientes):** 3 clientes concurrentes, 3 réplicas por etapa (incluye 3 Q3 Joins), 3 Load Balancers y 3 Monitores.

### 2. Generación manual del Compose (opcional)

Desde la raíz del repositorio se puede personalizar la cantidad de réplicas de cada componente:

```bash
./generar-compose.sh <archivo-salida> [clientes] [gateways] [tokenizers] [q4-wordcounters] [q5-avgpartials] [q5-filters] [q1-filters] [q2-filters] [q2-fetchers] [q3-joins] [load-balancers] [monitores]
```

Ejemplo (equivalente al escenario 4):

```bash
./generar-compose.sh golang/docker-compose.yaml 3 3 3 3 3 3 3 3 3 3 3 3
```

### 3. Levantar, monitorear y detener el clúster

Desde `golang/`:

```bash
# Compilar imágenes, iniciar los contenedores y seguir los logs
make up

# Seguir logs de todos los servicios
make logs

# Seguir logs filtrando por prefijo de servicio (ej: monitor, gateway, client, q4_word_counter)
make logs NODO=monitor

# Detener los servicios ordenadamente y eliminar volúmenes
make down
```

Mientras el sistema corre, la consola de administración de RabbitMQ queda disponible en `http://localhost:15672` (usuario y contraseña: `guest`).

Para ejecutar el notebook de referencia, comparar resultados, inyectar caídas con el Chaos Monkey (`simular_fallas.py`) o medir performance contra Escalabilidad, consultar [scripts/README.md](scripts/README.md).
