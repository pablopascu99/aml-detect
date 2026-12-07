# Origen y licencia de los datos

Los ficheros de `samples/` y `source/reference/` son **obras derivadas** del dataset:

> Huda, S. et al. *AMLNet – Synthetic Anti-Money Laundering Benchmark Dataset, Version 2.0*. Zenodo, 2026.
> DOI: [10.5281/zenodo.21237971](https://doi.org/10.5281/zenodo.21237971) · Registro: <https://zenodo.org/records/21237971>

Publicado bajo licencia **Creative Commons Atribución-NoComercial 4.0 Internacional (CC BY-NC 4.0)**:
<https://creativecommons.org/licenses/by-nc/4.0/legalcode.es>

Las obras derivadas de este directorio se distribuyen bajo la misma licencia (CC BY-NC 4.0), exclusivamente con fines de investigación y docencia en el marco de un Trabajo Fin de Máster. Su uso comercial requiere el permiso previo de los autores del dataset original. Este proyecto no reclama la autoría ni la propiedad de AMLNet, de su estructura, tipologías, etiquetas ni escenarios.

Los datos son íntegramente sintéticos y no contienen información de clientes reales.

## Modificaciones respecto al original

El fichero original (`AMLNet_v2_transactions.csv`) no se redistribuye. Sobre él se han aplicado, con los scripts de `source/`:

1. **Normalización** (`prepare_aml_dataset.py`): identificador `transaction_id`, extracción de la fecha del campo `metadata` y separación en capas `transactions`, `enrichment`, `labels` y `typology_details`.
2. **Europeización** (`europeanize.py`): el contexto australiano se traslada al europeo (IBAN sintéticos, raíles SEPA y de tarjeta, importes en EUR, países y ciudades de la UE y terceros países de alto riesgo, residencia fija por cuenta). Se conservan identificadores, importes, etiquetas, tipologías y relaciones entre cuentas. Detalle en [source/README.md](../source/README.md) §8.
3. **Recortes** (`make_samples.py`): subconjuntos por ventana temporal o por casos de blanqueo, descritos en el `manifest.json` de cada carpeta y en [source/README.md](../source/README.md) §9.

## Reproducir los datos desde la fuente

1. Descargar `AMLNet_v2_transactions.csv` del registro de Zenodo y guardarlo en `source/original/`.
2. Ejecutar desde `source/`:

```bash
python prepare_aml_dataset.py
python europeanize.py
python make_samples.py
```
