#!/usr/bin/env python3
import argparse
import csv
import os
import sys
from collections import Counter

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def leer_lineas(ruta):
    with open(ruta, encoding="utf-8") as archivo:
        return [linea.rstrip("\n") for linea in archivo if linea.strip()]


def pares_sistema(ruta):
    pares = []
    for linea in leer_lineas(ruta):
        clave, valor = linea.rsplit(",", 1)
        pares.append((clave, int(valor)))
    return pares


def pares_notebook(ruta):
    with open(ruta, newline="", encoding="utf-8") as archivo:
        filas = list(csv.reader(archivo))
    return [(clave, int(valor)) for clave, valor in filas[1:]]


def filas_q2_notebook(ruta):
    with open(ruta, newline="", encoding="utf-8") as archivo:
        return [(fila["url"], fila["name"]) for fila in csv.DictReader(archivo)]


def filas_q2_sistema(ruta):
    with open(ruta, newline="", encoding="utf-8") as archivo:
        reader = csv.DictReader(archivo)
        columnas = set(reader.fieldnames or [])
        if not {"image_id", "name", "url", "file"}.issubset(columnas):
            raise KeyError("faltan columnas base de Q2")
        tiene_estado = "status" in columnas
        tiene_error = "error_kind" in columnas
        if tiene_estado != tiene_error:
            raise KeyError("status y error_kind deben aparecer juntos")

        filas = []
        for fila in reader:
            archivo_imagen = (fila.get("file") or "").strip()
            filas.append({
                "image_id": (fila.get("image_id") or "").strip(),
                "name": fila.get("name") or "",
                "url": fila.get("url") or "",
                "file": archivo_imagen,
                "status": (fila.get("status") or "").strip() if tiene_estado else ("downloaded" if archivo_imagen else "failed"),
                "error_kind": (fila.get("error_kind") or "").strip() if tiene_error else ("" if archivo_imagen else "legacy_unknown"),
                "require_id": tiene_estado,
                "base_dir": os.path.dirname(ruta),
            })
        return filas


def analizar_q2(esperado, obtenido):
    esperadas = Counter(esperado)
    obtenidas = Counter((fila["url"], fila["name"]) for fila in obtenido)
    estadisticas = Counter({
        "esperadas": sum(esperadas.values()),
        "terminales": 0,
        "descargadas": 0,
        "fallidas": 0,
        "invalidas": 0,
        "faltantes": sum((esperadas - obtenidas).values()),
        "extras": sum((obtenidas - esperadas).values()),
    })
    causas = Counter()

    for fila in obtenido:
        valida = not fila["require_id"] or bool(fila["image_id"])

        if fila["status"] == "downloaded":
            ruta_imagen = os.path.join(fila["base_dir"], fila["file"])
            valida = valida and bool(fila["file"]) and not fila["error_kind"]
            valida = valida and os.path.isfile(ruta_imagen) and os.path.getsize(ruta_imagen) > 0
        elif fila["status"] == "failed":
            valida = valida and not fila["file"] and bool(fila["error_kind"])
        else:
            valida = False

        if not valida:
            estadisticas["invalidas"] += 1
        elif fila["status"] == "downloaded":
            estadisticas["descargadas"] += 1
        else:
            estadisticas["fallidas"] += 1
            causas[fila["error_kind"]] += 1

    estadisticas["terminales"] = estadisticas["descargadas"] + estadisticas["fallidas"]
    return {
        **estadisticas,
        "causas": causas,
        "tasa_exito": estadisticas["descargadas"] / estadisticas["esperadas"] * 100 if estadisticas["esperadas"] else 0.0,
    }


def comparar_filas(esperado, obtenido):
    esperadas, obtenidas = Counter(esperado), Counter(obtenido)
    if esperadas == obtenidas:
        return "OK", f"{len(obtenido)} filas"
    solo_notebook = sum((esperadas - obtenidas).values())
    solo_sistema = sum((obtenidas - esperadas).values())
    return "DIFF", f"{solo_notebook} filas solo en el notebook, {solo_sistema} solo en el sistema"


def comparar_palabras(esperado, obtenido):
    esperadas, obtenidas = set(esperado), set(obtenido)
    repetidas = len(obtenido) - len(obtenidas)
    if esperadas == obtenidas and not repetidas:
        return "OK", f"{len(obtenido)} palabras"
    return "DIFF", (
        f"{len(esperadas - obtenidas)} palabras solo en el notebook, "
        f"{len(obtenidas - esperadas)} solo en el sistema, {repetidas} repetidas en el sistema"
    )


def solo_empates(esperado, obtenido):
    if not esperado or len(esperado) != len(obtenido):
        return False
    corte = min(valor for _, valor in esperado)
    if corte != min(valor for _, valor in obtenido):
        return False
    por_encima = lambda pares: {(clave, valor) for clave, valor in pares if valor > corte}
    return por_encima(esperado) == por_encima(obtenido)


def comparar_top(esperado, obtenido):
    if dict(esperado) == dict(obtenido):
        detalle = f"{len(obtenido)} filas"
        if esperado != obtenido:
            detalle += " (el orden difiere solo dentro de empates)"
        return "OK", detalle
    if solo_empates(esperado, obtenido):
        return "EMPATE", "mismas palabras por encima del corte; cambia cuales de las empatadas entran al final"
    return "DIFF", "el top 20 no coincide"


def comparar_q2(esperado, obtenido):
    analisis = analizar_q2(esperado, obtenido)
    detalle = (
        f"{analisis['descargadas']}/{analisis['esperadas']} descargadas verificadas "
        f"({analisis['tasa_exito']:.1f}%), {analisis['fallidas']} fallidas"
    )
    if analisis["causas"]:
        causas = ", ".join(f"{causa}={cantidad}" for causa, cantidad in sorted(analisis["causas"].items()))
        detalle += f"; causas: {causas}"
    if analisis["faltantes"] or analisis["extras"] or analisis["invalidas"]:
        detalle += (
            f"; faltantes={analisis['faltantes']}, extras={analisis['extras']}, "
            f"inválidas={analisis['invalidas']}"
        )
        return "DIFF", detalle
    if analisis["fallidas"]:
        return "PARCIAL", detalle
    return "OK", detalle


CONSULTAS = [
    ("Q1", "q1.csv", "q1_results.csv", pares_notebook, pares_sistema, comparar_filas),
    ("Q2", "q2.csv", "q2_results.csv", filas_q2_notebook, filas_q2_sistema, comparar_q2),
    ("Q3", "q3.csv", "q3_results.csv", leer_lineas, leer_lineas, comparar_palabras),
    ("Q4", "q4.csv", "q4_results.csv", pares_notebook, pares_sistema, comparar_top),
    ("Q5", "q5.csv", "q5_results.csv", pares_notebook, pares_sistema, comparar_filas),
]


def comparar_consulta(consulta, carpeta_notebook, carpeta_sistema):
    nombre, archivo_notebook, archivo_sistema, leer_notebook, leer_sistema, comparar = consulta
    ruta_notebook = os.path.join(carpeta_notebook, archivo_notebook)
    ruta_sistema = os.path.join(carpeta_sistema, archivo_sistema)
    for ruta in (ruta_notebook, ruta_sistema):
        if not os.path.exists(ruta):
            return "FALTA", ruta
    try:
        return comparar(leer_notebook(ruta_notebook), leer_sistema(ruta_sistema))
    except (OSError, ValueError, KeyError, csv.Error) as error:
        return "ERROR", f"no se pudo leer un archivo ({error})"


def main():
    parser = argparse.ArgumentParser(description="Compara las salidas del sistema con las del notebook, cliente por cliente.")
    parser.add_argument("--sistema", default=os.path.join(RAIZ, "output"), help="carpeta con client_N/qX_results.csv (por defecto output/)")
    parser.add_argument("--notebook", default=os.path.join(RAIZ, "output_notebook"), help="carpeta con client_N/qX.csv (por defecto output_notebook/)")
    parser.add_argument("--clientes", nargs="+", type=int, default=[0, 1, 2], help="clientes a comparar (por defecto 0 1 2)")
    args = parser.parse_args()

    estados = Counter()
    for cliente in args.clientes:
        for consulta in CONSULTAS:
            estado, detalle = comparar_consulta(
                consulta,
                os.path.join(args.notebook, f"client_{cliente}"),
                os.path.join(args.sistema, f"client_{cliente}"),
            )
            estados[estado] += 1
            print(f"client_{cliente}  {consulta[0]}  {estado:8}  {detalle}")

    print()
    resumen = ", ".join(f"{cantidad} {estado}" for estado, cantidad in sorted(estados.items()))
    hay_error = any(estados[estado] for estado in ("PARCIAL", "DIFF", "FALTA", "ERROR"))
    print(f"Resumen: {resumen}.", "HAY DIFERENCIAS" if hay_error else "Todo coincide con el notebook.")
    return 1 if hay_error else 0


if __name__ == "__main__":
    sys.exit(main())
