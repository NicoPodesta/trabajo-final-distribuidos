#!/usr/bin/env python3
import argparse
import csv
from datetime import datetime
import os
import shutil
import statistics
import subprocess
import tempfile
import time

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SALIDA_DIR = os.path.join(RAIZ, "output", "performance")
TAG_ESCALABILIDAD = "tp-escalabilidad"
TOPOLOGIA_WORKERS = ["3"] * 10
TOPOLOGIA_TOLERANCIA = TOPOLOGIA_WORKERS + ["3", "3"]


def ejecutar(cmd, cwd=None, check=False, capture=True):
    res = subprocess.run(cmd, cwd=cwd, capture_output=capture, text=True)
    if check and res.returncode != 0:
        raise RuntimeError(f"Fallo {' '.join(cmd)}: {(res.stderr or res.stdout).strip()}")
    return res


def bajar_stack(compose):
    ejecutar(["docker", "compose", "-f", compose, "stop", "-t", "5"])
    ejecutar(["docker", "compose", "-f", compose, "down", "-v", "--remove-orphans"])


def esperar_sistema(servicios, timeout=90.0):
    pendientes = {s: "Accepting connections..." for s in servicios if s.startswith("gateway_")}
    pendientes.update({s: "Consuming abstracts from RabbitMQ..." for s in servicios if s.startswith("tokenizer_")})
    limite = time.monotonic() + timeout
    while pendientes and time.monotonic() < limite:
        for nombre, marca in list(pendientes.items()):
            res = ejecutar(["docker", "logs", nombre])
            if marca in (res.stdout + res.stderr):
                pendientes.pop(nombre, None)
        if pendientes:
            time.sleep(0.5)
    if pendientes:
        raise RuntimeError(f"Timeout esperando inicio del sistema: {', '.join(sorted(pendientes))}")
    time.sleep(5)


def esperar_clientes(clientes, timeout=1800.0):
    limite = time.monotonic() + timeout
    while time.monotonic() < limite:
        pendientes = False
        for c in clientes:
            res = ejecutar(["docker", "inspect", "--format", "{{.State.Status}} {{.State.ExitCode}}", c])
            status, code = (res.stdout.strip().split() + ["unknown", "-1"])[:2]
            if status == "exited" and code != "0":
                raise RuntimeError(f"{c} fallo con exit code {code}")
            if status != "exited":
                pendientes = True
        if not pendientes:
            return
        time.sleep(0.5)
    raise RuntimeError(f"Timeout ({timeout}s) esperando clientes")


def medir_version(nombre, raiz_trabajo, compose, runs):
    res = ejecutar(["docker", "compose", "-f", compose, "config", "--services"], check=True)
    servicios = [s.strip() for s in res.stdout.splitlines() if s.strip()]
    clientes = sorted(s for s in servicios if s.startswith("client_"))
    sistema = [s for s in servicios if not s.startswith("client_")]

    print(f"\n[{nombre}] Construyendo imagenes...", flush=True)
    ejecutar(["docker", "compose", "-f", compose, "build"], check=True, capture=False)

    tiempos = []
    try:
        for i in range(1, runs + 1):
            print(f"[{nombre}] Corrida {i}/{runs}...", flush=True)
            bajar_stack(compose)
            for c in clientes:
                carpeta = os.path.join(raiz_trabajo, "output", c)
                shutil.rmtree(carpeta, ignore_errors=True)
                os.makedirs(carpeta, exist_ok=True)

            ejecutar(["docker", "compose", "-f", compose, "up", "--remove-orphans", "-d", *sistema], check=True)
            esperar_sistema(sistema)

            t0 = time.monotonic()
            ejecutar(["docker", "compose", "-f", compose, "up", "-d", "--no-deps", *clientes], check=True)
            esperar_clientes(clientes)
            duracion = round(time.monotonic() - t0, 2)
            tiempos.append(duracion)
            print(f"[{nombre}] Corrida {i}/{runs}: {duracion}s", flush=True)
    finally:
        bajar_stack(compose)

    return tiempos


def medir_escalabilidad(runs):
    tmp = tempfile.mkdtemp(prefix="wiki-perf-")
    try:
        ejecutar(["git", "worktree", "add", "--detach", tmp, TAG_ESCALABILIDAD], cwd=RAIZ, check=True)
        dst_input = os.path.join(tmp, "input")
        if os.path.lexists(dst_input):
            shutil.rmtree(dst_input) if os.path.isdir(dst_input) and not os.path.islink(dst_input) else os.unlink(dst_input)
        os.symlink(os.path.join(RAIZ, "input"), dst_input)

        compose = os.path.join(tmp, "golang", "docker-compose.yaml")
        ejecutar(["bash", os.path.join(tmp, "generar-compose.sh"), compose, *TOPOLOGIA_WORKERS], cwd=tmp, check=True)
        return medir_version(TAG_ESCALABILIDAD, tmp, compose, runs)
    finally:
        ejecutar(["git", "worktree", "remove", "--force", tmp], cwd=RAIZ)
        shutil.rmtree(tmp, ignore_errors=True)


def medir_tolerancia(runs):
    compose = os.path.join(RAIZ, "golang", ".docker-compose.perf.yaml")
    try:
        ejecutar(["bash", os.path.join(RAIZ, "generar-compose.sh"), compose, *TOPOLOGIA_TOLERANCIA], cwd=RAIZ, check=True)
        return medir_version("tolerancia", RAIZ, compose, runs)
    finally:
        if os.path.exists(compose):
            os.unlink(compose)


def armar_tabla(resultados):
    base_avg = statistics.mean(resultados[0][1])
    lineas = [
        "| Version | Promedio (s) | Delta | Min / Max (s) | Corridas (s) |",
        "| :--- | ---: | ---: | :---: | :--- |",
    ]
    for nombre, tiempos in resultados:
        avg = round(statistics.mean(tiempos), 2)
        delta = "baseline" if nombre == resultados[0][0] else f"{(avg - base_avg) / base_avg * 100:+.1f}%"
        lista = ", ".join(str(t) for t in tiempos)
        lineas.append(f"| {nombre} | {avg} | {delta} | {min(tiempos)} / {max(tiempos)} | {lista} |")
    return "\n".join(lineas) + "\n"


def guardar_reporte(ruta, resultados):
    os.makedirs(os.path.dirname(ruta), exist_ok=True)
    base_avg = statistics.mean(resultados[0][1])
    with open(ruta, "w", newline="", encoding="utf-8") as archivo:
        writer = csv.writer(archivo)
        writer.writerow(["version", "promedio_seg", "delta_pct", "min_seg", "max_seg", "corridas_seg"])
        for nombre, tiempos in resultados:
            avg = round(statistics.mean(tiempos), 2)
            delta = "0.0" if nombre == resultados[0][0] else f"{(avg - base_avg) / base_avg * 100:+.1f}"
            writer.writerow([nombre, avg, delta, min(tiempos), max(tiempos), ";".join(str(t) for t in tiempos)])


def main():
    p = argparse.ArgumentParser(description="Compara tiempo de ejecucion: TP Escalabilidad vs TP Tolerancia.")
    p.add_argument("--runs", type=int, default=3, help="Repeticiones por version (default: 3)")
    args = p.parse_args()

    resultados = [
        (TAG_ESCALABILIDAD, medir_escalabilidad(args.runs)),
        ("tolerancia", medir_tolerancia(args.runs)),
    ]
    ruta = os.path.join(SALIDA_DIR, f"performance_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv")
    guardar_reporte(ruta, resultados)
    print(f"\n{armar_tabla(resultados)}\nGuardado en: {ruta}")


if __name__ == "__main__":
    main()
