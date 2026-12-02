#!/usr/bin/env python3
import argparse
import csv
from collections import Counter
from datetime import datetime
import os
import shutil
import statistics
import subprocess
import tempfile
import time

from comparar import analizar_q2, filas_q2_notebook, filas_q2_sistema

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
        for cliente in clientes:
            res = ejecutar(["docker", "inspect", "--format", "{{.State.Status}} {{.State.ExitCode}}", cliente])
            status, code = (res.stdout.strip().split() + ["unknown", "-1"])[:2]
            if status == "exited" and code != "0":
                raise RuntimeError(f"{cliente} fallo con exit code {code}")
            if status != "exited":
                pendientes = True
        if not pendientes:
            return
        time.sleep(0.5)
    raise RuntimeError(f"Timeout ({timeout}s) esperando clientes")


def validar_referencias(clientes, carpeta_notebook):
    for cliente in clientes:
        ruta = os.path.join(carpeta_notebook, cliente, "q2.csv")
        if not os.path.isfile(ruta):
            raise RuntimeError(f"Falta la referencia Q2 del notebook: {ruta}")


def medir_q2(raiz_trabajo, clientes, carpeta_notebook):
    totales = Counter()
    causas = Counter()
    for cliente in clientes:
        esperado = filas_q2_notebook(os.path.join(carpeta_notebook, cliente, "q2.csv"))
        obtenido = filas_q2_sistema(os.path.join(raiz_trabajo, "output", cliente, "q2_results.csv"))
        analisis = analizar_q2(esperado, obtenido)
        for campo in ("esperadas", "terminales", "descargadas", "fallidas", "faltantes", "extras", "invalidas"):
            totales[campo] += analisis[campo]
        causas.update(analisis["causas"])

    return {
        **totales,
        "causas": causas,
        "tasa_exito": totales["descargadas"] / totales["esperadas"] * 100 if totales["esperadas"] else 0.0,
    }


def medir_version(nombre, raiz_trabajo, compose, runs, carpeta_notebook):
    res = ejecutar(["docker", "compose", "-f", compose, "config", "--services"], check=True)
    servicios = [s.strip() for s in res.stdout.splitlines() if s.strip()]
    clientes = sorted(s for s in servicios if s.startswith("client_"))
    sistema = [s for s in servicios if not s.startswith("client_")]
    validar_referencias(clientes, carpeta_notebook)

    print(f"\n[{nombre}] Construyendo imagenes...", flush=True)
    ejecutar(["docker", "compose", "-f", compose, "build"], check=True, capture=False)

    corridas = []
    try:
        for i in range(1, runs + 1):
            print(f"[{nombre}] Corrida {i}/{runs}...", flush=True)
            bajar_stack(compose)
            for cliente in clientes:
                carpeta = os.path.join(raiz_trabajo, "output", cliente)
                shutil.rmtree(carpeta, ignore_errors=True)
                os.makedirs(carpeta, exist_ok=True)

            ejecutar(["docker", "compose", "-f", compose, "up", "--remove-orphans", "-d", *sistema], check=True)
            esperar_sistema(sistema)

            t0 = time.monotonic()
            ejecutar(["docker", "compose", "-f", compose, "up", "-d", "--no-deps", *clientes], check=True)
            esperar_clientes(clientes)
            duracion = round(time.monotonic() - t0, 2)
            q2 = medir_q2(raiz_trabajo, clientes, carpeta_notebook)
            corridas.append({"duracion": duracion, "q2": q2})
            print(
                f"[{nombre}] Corrida {i}/{runs}: {duracion}s; "
                f"Q2 {q2['descargadas']}/{q2['esperadas']} descargadas ({q2['tasa_exito']:.1f}%)",
                flush=True,
            )
    finally:
        bajar_stack(compose)

    return corridas


def medir_escalabilidad(runs, carpeta_notebook):
    tmp = tempfile.mkdtemp(prefix="wiki-perf-")
    try:
        ejecutar(["git", "worktree", "add", "--detach", tmp, TAG_ESCALABILIDAD], cwd=RAIZ, check=True)
        dst_input = os.path.join(tmp, "input")
        if os.path.lexists(dst_input):
            shutil.rmtree(dst_input) if os.path.isdir(dst_input) and not os.path.islink(dst_input) else os.unlink(dst_input)
        os.symlink(os.path.join(RAIZ, "input"), dst_input)

        compose = os.path.join(tmp, "golang", "docker-compose.yaml")
        ejecutar(["bash", os.path.join(tmp, "generar-compose.sh"), compose, *TOPOLOGIA_WORKERS], cwd=tmp, check=True)
        return medir_version(TAG_ESCALABILIDAD, tmp, compose, runs, carpeta_notebook)
    finally:
        ejecutar(["git", "worktree", "remove", "--force", tmp], cwd=RAIZ)
        shutil.rmtree(tmp, ignore_errors=True)


def medir_tolerancia(runs, carpeta_notebook):
    compose = os.path.join(RAIZ, "golang", ".docker-compose.perf.yaml")
    try:
        ejecutar(["bash", os.path.join(RAIZ, "generar-compose.sh"), compose, *TOPOLOGIA_TOLERANCIA], cwd=RAIZ, check=True)
        return medir_version("tolerancia", RAIZ, compose, runs, carpeta_notebook)
    finally:
        if os.path.exists(compose):
            os.unlink(compose)


def duraciones(corridas):
    return [corrida["duracion"] for corrida in corridas]


def armar_tabla(resultados):
    base_avg = statistics.mean(duraciones(resultados[0][1]))
    lineas = [
        "| Version | Promedio (s) | Delta | Min / Max (s) | Q2 exito por corrida |",
        "| :--- | ---: | ---: | :---: | :--- |",
    ]
    for nombre, corridas in resultados:
        tiempos = duraciones(corridas)
        avg = round(statistics.mean(tiempos), 2)
        delta = "baseline" if nombre == resultados[0][0] else f"{(avg - base_avg) / base_avg * 100:+.1f}%"
        tasas = ", ".join(f"{corrida['q2']['tasa_exito']:.1f}%" for corrida in corridas)
        lineas.append(f"| {nombre} | {avg} | {delta} | {min(tiempos)} / {max(tiempos)} | {tasas} |")
    return "\n".join(lineas) + "\n"


def guardar_reporte(ruta, resultados):
    os.makedirs(os.path.dirname(ruta), exist_ok=True)
    with open(ruta, "w", newline="", encoding="utf-8") as archivo:
        writer = csv.writer(archivo)
        writer.writerow([
            "version", "corrida", "duracion_seg", "q2_esperadas", "q2_terminales",
            "q2_descargadas", "q2_fallidas", "q2_faltantes", "q2_extras",
            "q2_invalidas", "q2_tasa_exito_pct", "q2_error_kinds",
        ])
        for nombre, corridas in resultados:
            for numero, corrida in enumerate(corridas, start=1):
                q2 = corrida["q2"]
                causas = ";".join(f"{causa}={cantidad}" for causa, cantidad in sorted(q2["causas"].items()))
                writer.writerow([
                    nombre, numero, corrida["duracion"], q2["esperadas"], q2["terminales"],
                    q2["descargadas"], q2["fallidas"], q2["faltantes"], q2["extras"],
                    q2["invalidas"], f"{q2['tasa_exito']:.2f}", causas,
                ])


def main():
    parser = argparse.ArgumentParser(description="Compara tiempo y resultados Q2: TP Escalabilidad vs TP Tolerancia.")
    parser.add_argument("--runs", type=int, default=3, help="Repeticiones por version (default: 3)")
    parser.add_argument("--notebook", default=os.path.join(RAIZ, "output_notebook"), help="carpeta con client_N/q2.csv")
    args = parser.parse_args()

    resultados = [
        (TAG_ESCALABILIDAD, medir_escalabilidad(args.runs, args.notebook)),
        ("tolerancia", medir_tolerancia(args.runs, args.notebook)),
    ]
    marca = datetime.now().strftime("%Y%m%d_%H%M%S")
    ruta = os.path.join(SALIDA_DIR, f"performance_{marca}.csv")
    guardar_reporte(ruta, resultados)
    print(f"\n{armar_tabla(resultados)}\nGuardado en: {ruta}")


if __name__ == "__main__":
    main()
