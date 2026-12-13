import os
import time
import re
import pprint as pp
from elasticsearch import Elasticsearch, helpers
from collections import defaultdict

_WORD_RE = re.compile(r'(?:(?![0-9])\w)+', re.UNICODE)


def get_words(cad):
    """ Extrae palabras en minúsculas """
    return (m.group().lower() for m in _WORD_RE.finditer(cad))




class CompleteIndex:


    def __init__(self, directorio):
        self.docs = []
        self.index = defaultdict(list)  # Diccionario para almacenar el índice invertido
        for root, dirs, files in os.walk(directorio):
            for nombre in files:
                rutaCompleta = os.path.join(root, nombre)
                rutaLimpia = os.path.normpath(rutaCompleta).replace(os.sep, "/")
                try:
                    with open(rutaCompleta, "r", encoding="iso-8859-1", errors="ignore") as f:
                        texto = f.read()
                        tokens = get_words(texto)

                        doc_id = len(self.docs)
                        self.docs.append(rutaLimpia)

                        for i, palabra in enumerate(tokens, start=1):
                            carcamusa = self.index[palabra]
                            if carcamusa and carcamusa[-1][0] == doc_id:
                                carcamusa[-1][1].append(i)
                            else:
                                carcamusa.append((doc_id, [i]))

                except Exception as e:
                    print(f"No se pudo leer {rutaCompleta}: {e}")


    def consulta_frase(self, frase):
        resultados = set()  # Conjunto de resultados
        palabras = list(get_words(frase))
        if not palabras or any(palabra not in self.index for palabra in palabras):
            return resultados
        indice_de_listas = [self.index[palabra] for palabra in palabras]
        if len(palabras) == 1:
            return {self.docs[doc_id] for doc_id, _ in indice_de_listas[0]}


        doc_ids = set(doc_id for doc_id, _ in indice_de_listas[0])
        for lista in indice_de_listas[1:]:
            doc_ids.intersection_update(doc_id for doc_id, _ in lista)

        if not doc_ids:
            return resultados

        diccionariotoWapo = defaultdict(dict)

        for palabra in set(palabras):
            for archivo, lista in self.index[palabra]:
                if archivo in doc_ids:
                    diccionariotoWapo[palabra][archivo] = set(lista)


        primera_palabra = palabras[0]
        for archivo in doc_ids:
            posiciones_inicio = diccionariotoWapo[primera_palabra][archivo]

            for pos in posiciones_inicio:
                if all((pos + i) in diccionariotoWapo[palabras[i]][archivo] for i in range(1, len(palabras))):
                    resultados.add(self.docs[archivo])
                    break

        return resultados


class ElasticIndex:

    def __init__(self, directorio, index_name="practica_sgdi", host="http://localhost:9200"):
        self.es = Elasticsearch(host)
        self.index_name = index_name

        # 1. Borramos el índice si ya existía de una ejecución anterior
        if self.es.indices.exists(index=self.index_name):
            self.es.indices.delete(index=self.index_name)

        # 2. Configuramos un analizador equivalente a tu regex (?:(?![0-9])\w)+
        #    Separa por caracteres no alfanuméricos, elimina dígitos y pasa a minúsculas.
        configuracion_indice = {
            "settings": {
                "number_of_shards": 1,
                "number_of_replicas": 0,
                "analysis": {
                    "tokenizer": {
                        "solo_letras_guion": {
                            "type": "pattern",
                            "pattern": r"[^\p{L}_]+"
                        }
                    },
                    "analyzer": {
                        "analizador_sgdi": {
                            "type": "custom",
                            "tokenizer": "solo_letras_guion",
                            "filter": ["lowercase"]
                        }
                    }
                }
            },
            "mappings": {
                "properties": {
                    "ruta": {"type": "keyword"},
                    "contenido": {
                        "type": "text",
                        "analyzer": "analizador_sgdi"
                    }
                }
            }
        }
        self.es.indices.create(index=self.index_name, body=configuracion_indice)

        # 3. Generador para leer los archivos e indexarlos en lotes (Bulk API)
        def generar_documentos():
            doc_id = 0
            for root, _, files in os.walk(directorio):
                for nombre in files:
                    ruta_completa = os.path.join(root, nombre)
                    ruta_limpia = os.path.normpath(ruta_completa).replace(os.sep, "/")
                    try:
                        with open(ruta_completa, "r", encoding="iso-8859-1", errors="ignore") as f:
                            yield {
                                "_index": self.index_name,
                                "_id": doc_id,
                                "_source": {
                                    "ruta": ruta_limpia,
                                    "contenido": f.read()
                                }
                            }
                            doc_id += 1
                    except Exception as e:
                        print(f"No se pudo leer {ruta_completa}: {e}")

        # Enviamos en bloques de 1000 documentos
        helpers.bulk(self.es, generar_documentos(), chunk_size=1000)

        # Forzamos el refresh para que todos los documentos sean buscables inmediatamente
        self.es.indices.refresh(index=self.index_name)

    def consulta_frase(self, frase):
        # match_phrase exige todas las palabras en orden consecutivo
        query = {
            "query": {
                "match_phrase": {
                    "contenido": frase
                }
            },
            "_source": ["ruta"],
            "size": 10000  # Límite máximo de resultados por defecto en ES
        }
        respuesta = self.es.search(index=self.index_name, body=query)
        return {hit["_source"]["ruta"] for hit in respuesta["hits"]["hits"]}

    # 2. Añade este método a tu clase ElasticIndex:
    def busqueda_avanzada(self, texto_usuario):
        query = {
            "query": {
                "bool": {
                    "should": [
                        # A) Lenguaje natural + relevancia BM25 (entenderá plurales y raíces)
                        {
                            "match": {
                                "contenido.ingles": {
                                    "query": texto_usuario,
                                    "boost": 2.0  # Da más peso si coincide la raíz gramatical
                                }
                            }
                        },
                        # B) Tolerancia a erratas tipográficas (distancia de Levenshtein)
                        {
                            "match": {
                                "contenido": {
                                    "query": texto_usuario,
                                    "fuzziness": "AUTO"  # Tolera 1-2 letras mal escritas
                                }
                            }
                        }
                    ]
                }
            },
            "_source": ["ruta"],
            # C) Resaltado automático del fragmento donde encontró la coincidencia
            "highlight": {
                "fields": {
                    "contenido": {"fragment_size": 120, "number_of_fragments": 1}
                }
            },
            "size": 5
        }

        respuesta = self.es.search(index=self.index_name, body=query)

        resultados = []
        for hit in respuesta["hits"]["hits"]:
            fragmento = hit.get("highlight", {}).get("contenido", [""])[0]
            resultados.append({
                "ruta": hit["_source"]["ruta"],
                "score_bm25": round(hit["_score"], 2),
                "fragmento": fragmento.replace("\n", " ")
            })
        return resultados


if __name__ == "__main__":
    ruta_datos = "Buscadorelastico/20news-18828"

    t0 = time.perf_counter()
    indice = CompleteIndex(ruta_datos)
    t_index = time.perf_counter() - t0
    print(f"Tiempo de indexación práctica: {t_index:.3f} s")

    t0 = time.perf_counter()
    resultados = indice.consulta_frase("either terrestrial or alien")
    t_query = (time.perf_counter() - t0) * 1000
    print(f"Tiempo de consulta práctica:   {t_query:.3f} ms ({len(resultados)} docs)")
    print(resultados)

    t0 = time.perf_counter()
    resultados = indice.consulta_frase("in the case of")
    t_query = (time.perf_counter() - t0) * 1000
    print(f"Tiempo de consulta2 práctica:   {t_query:.3f} ms ({len(resultados)} docs)")
    print(resultados)

    t0 = time.perf_counter()
    resultados = indice.consulta_frase("terrestial ailens")
    t_query = (time.perf_counter() - t0) * 1000
    print(f"Tiempo de consulta3 práctica:   {t_query:.3f} ms ({len(resultados)} docs)")
    print(resultados)

    t0 = time.perf_counter()
    indice_es = ElasticIndex(ruta_datos)
    t_index = time.perf_counter() - t0
    print(f"Tiempo de indexación elasticsearch: {t_index:.3f} s")

    t0 = time.perf_counter()
    resultados = indice_es.consulta_frase("either terrestrial or alien")
    t_query = (time.perf_counter() - t0) * 1000
    print(f"Tiempo de consulta elasticsearch:   {t_query:.3f} ms ({len(resultados)} docs)")
    print(resultados)

    t0 = time.perf_counter()
    resultados = indice_es.consulta_frase("in the case of")
    t_query = (time.perf_counter() - t0) * 1000
    print(f"Tiempo de consulta2 elasticsearch:   {t_query:.3f} ms ({len(resultados)} docs)")
    print(resultados)

    t0 = time.perf_counter()
    resultados = indice_es.busqueda_avanzada("terrestial ailens")
    t_query = (time.perf_counter() - t0) * 1000
    print(f"Tiempo de consulta3 elasticsearch:   {t_query:.3f} ms ({len(resultados)} docs)")
    print(resultados)
