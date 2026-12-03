"""Pruebas automatizadas de invariantes ML, split temporal y capa de decisión."""

from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from src.models.decision_rules import aplicar_capa_decision, generar_resumen_decisiones
from src.models.train_models import entrenar_y_evaluar


RAIZ = Path(__file__).resolve().parents[1]
RUTA_FEATURES = RAIZ / "data/processed/dataset_ml_features.csv"
RUTA_DECISIONES_REF = RAIZ / "data/processed/ejemplo_decisiones_test_2025.csv"


@pytest.fixture
def resultado_entrenamiento(tmp_path, monkeypatch):
    """Ejecuta entrenar_y_evaluar aislado en tmp_path sin tocar artefactos del repo."""
    (tmp_path / "data/processed").mkdir(parents=True)
    monkeypatch.chdir(tmp_path)
    resultado = entrenar_y_evaluar(
        ruta_data=str(RUTA_FEATURES),
        guardar_graficas=False,
    )
    return resultado, tmp_path / "data/processed/ejemplo_decisiones_test_2025.csv"


def test_invariantes_clasificacion_out_of_time(resultado_entrenamiento):
    """Verifica ROC-AUC y métricas clave de Regresión Logística y KNN (k=5) en Test 2025."""
    resultado, _ = resultado_entrenamiento
    df_clf = resultado["resultados_clasificacion"].set_index("Modelo")

    assert set(df_clf.index) == {
        "Regresión Logística (Baseline)",
        "KNN Classifier (Avanzado, k=5)",
    }

    lr = df_clf.loc["Regresión Logística (Baseline)"]
    assert np.isclose(lr["ROC-AUC"], 0.8427, atol=1e-4)
    assert np.isclose(lr["Accuracy"], 0.6417, atol=1e-4)
    assert np.isclose(lr["Precision"], 0.4062, atol=1e-4)
    assert np.isclose(lr["Recall"], 0.8387, atol=1e-4)
    assert np.isclose(lr["F1-Score"], 0.5474, atol=1e-4)
    assert np.isclose(lr["Train ROC-AUC"], 0.8050, atol=1e-4)
    assert np.isclose(lr["Train Accuracy"], 0.7818, atol=1e-4)

    knn = df_clf.loc["KNN Classifier (Avanzado, k=5)"]
    assert np.isclose(knn["ROC-AUC"], 0.8373, atol=1e-4)
    assert np.isclose(knn["Accuracy"], 0.7250, atol=1e-4)
    assert np.isclose(knn["Precision"], 0.4808, atol=1e-4)
    assert np.isclose(knn["Recall"], 0.8065, atol=1e-4)
    assert np.isclose(knn["F1-Score"], 0.6024, atol=1e-4)
    assert np.isclose(knn["Train ROC-AUC"], 0.9182, atol=1e-4)
    assert np.isclose(knn["Train Accuracy"], 0.8864, atol=1e-4)


def test_invariantes_regresion_lineal(resultado_entrenamiento):
    """Verifica R², MAE, RMSE y signos de coeficientes estructurales de Regresión Lineal."""
    resultado, _ = resultado_entrenamiento
    reg = resultado["metricas_regresion"]

    assert np.isclose(reg["R2"], 0.9920, atol=1e-4)
    assert np.isclose(reg["MAE"], 0.1066, atol=1e-4)
    assert np.isclose(reg["RMSE"], 0.1449, atol=1e-4)
    assert np.isclose(reg["R2_train"], 0.9712, atol=1e-4)
    assert np.isclose(reg["MAE_train"], 0.1221, atol=1e-4)
    assert np.isclose(reg["RMSE_train"], 0.1721, atol=1e-4)

    coefs = resultado["coeficientes_regresion"].set_index("Feature")["Coeficiente"]
    assert len(coefs) == 11
    assert np.isfinite(coefs.values).all()
    assert coefs["num__morosidad_lag1"] > 1.0
    assert coefs["cat__banco_id_Mibanco"] > 0.0
    assert coefs["num__tasa_referencia_lag1"] > 0.0
    assert coefs["cat__tipo_credito_id_Hipotecario"] < 0.0


def test_split_temporal_estricto_y_decisiones_exportadas(resultado_entrenamiento):
    """Verifica split 220/120 sin fuga temporal y paridad exacta del CSV de decisiones."""
    df_feat = pd.read_csv(RUTA_FEATURES)
    train = df_feat[df_feat["fecha_id"] <= "2024-12"]
    test = df_feat[df_feat["fecha_id"] >= "2025-01"]
    assert len(train) == 220
    assert len(test) == 120
    assert train["fecha_id"].max() == "2024-12"
    assert test["fecha_id"].min() == "2025-01"
    assert set(train["fecha_id"]).isdisjoint(set(test["fecha_id"]))

    resultado, ruta_exportada = resultado_entrenamiento
    assert ruta_exportada.exists()

    df_out = pd.read_csv(ruta_exportada)
    df_ref = pd.read_csv(RUTA_DECISIONES_REF)

    assert df_out.shape == (120, 12)
    assert list(df_out.columns) == list(df_ref.columns)
    assert int(df_out.isna().sum().sum()) == 0
    assert df_out["riesgo_real"].value_counts().to_dict() == {0: 89, 1: 31}
    assert df_out["nivel_riesgo"].value_counts().to_dict() == {
        "Medio": 65,
        "Alto": 37,
        "Bajo": 18,
    }
    # Cero falsos negativos en la banda de aprobación automática (Bajo, P < 0.35).
    bajo = df_out[df_out["nivel_riesgo"] == "Bajo"]
    assert int((bajo["riesgo_real"] == 1).sum()) == 0

    assert df_out["nivel_riesgo"].tolist() == df_ref["nivel_riesgo"].tolist()
    assert df_out["accion"].tolist() == df_ref["accion"].tolist()
    assert np.allclose(df_out["prob_riesgo"], df_ref["prob_riesgo"], atol=1e-12)
    assert len(resultado["decisiones"]) == 120


def test_rechaza_total_banca_multiple_en_entrenamiento(tmp_path, monkeypatch):
    """La compuerta de calidad debe abortar si Total Banca Múltiple aparece en el dataset."""
    df = pd.read_csv(RUTA_FEATURES)
    df.loc[0, "banco_id"] = "Total Banca Múltiple"
    ruta_alterada = tmp_path / "features_contaminadas.csv"
    df.to_csv(ruta_alterada, index=False)

    monkeypatch.chdir(tmp_path)
    with pytest.raises(AssertionError, match="Total Banca Múltiple"):
        entrenar_y_evaluar(ruta_data=str(ruta_alterada), guardar_graficas=False)


def test_rechaza_dataset_inexistente(tmp_path):
    """Un dataset ausente debe fallar explícitamente con FileNotFoundError."""
    with pytest.raises(FileNotFoundError):
        entrenar_y_evaluar(
            ruta_data=str(tmp_path / "no_existe.csv"),
            guardar_graficas=False,
        )


def test_capa_decision_fronteras_y_resumen():
    """Valida los cortes de probabilidad 0.35/0.65, defaults 0.3/0.7 y el resumen."""
    probs = [0.0, 0.3499, 0.35, 0.6499, 0.65, 1.0]
    df_dec = aplicar_capa_decision(probs, umbral_bajo=0.35, umbral_alto=0.65)
    assert df_dec["Nivel_Riesgo"].tolist() == [
        "Bajo", "Bajo", "Medio", "Medio", "Alto", "Alto",
    ]
    assert df_dec["Prioridad"].tolist() == [
        "Baja", "Baja", "Media", "Media", "Alta", "Alta",
    ]

    resumen = generar_resumen_decisiones(df_dec)
    assert int(resumen["Cantidad de Casos"].sum()) == len(probs)
    assert set(resumen["Nivel de Riesgo"]) == {"Bajo", "Medio", "Alto"}

    df_default = aplicar_capa_decision([0.29, 0.30, 0.69, 0.70])
    assert df_default["Nivel_Riesgo"].tolist() == ["Bajo", "Medio", "Medio", "Alto"]
