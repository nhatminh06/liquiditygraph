"""Binary probability metrics with explicit single-class handling."""

import numpy as np
from sklearn.metrics import (
    average_precision_score,
    balanced_accuracy_score,
    brier_score_loss,
    confusion_matrix,
    f1_score,
    precision_score,
    recall_score,
    roc_auc_score,
)


def metrics(labels, probabilities, threshold):
    y = np.asarray(labels)
    p = np.asarray(probabilities)
    if len(y) == 0:
        return {"rows": 0}
    if not np.isfinite(p).all() or np.any((p < 0) | (p > 1)):
        raise ValueError("invalid probabilities")
    predicted = p >= threshold
    both = len(np.unique(y)) == 2
    return {
        "rows": len(y),
        "positive": int(y.sum()),
        "average_precision": float(average_precision_score(y, p)) if both else None,
        "roc_auc": float(roc_auc_score(y, p)) if both else None,
        "precision": float(precision_score(y, predicted, zero_division=0)),
        "recall": float(recall_score(y, predicted, zero_division=0)),
        "f1": float(f1_score(y, predicted, zero_division=0)),
        "balanced_accuracy": float(balanced_accuracy_score(y, predicted))
        if both
        else None,
        "brier": float(brier_score_loss(y, p)),
        "confusion_matrix": confusion_matrix(y, predicted, labels=[0, 1]).tolist(),
    }
