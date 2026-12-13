
import sys
import csv

from pathlib import Path
from statistics import mean


# ==========================================
# PROJECT CONFIGURATION
# ==========================================

BASE_DIR = Path(__file__).resolve().parent.parent

sys.path.insert(0, str(BASE_DIR))

from data_provider.signal_generator import generate_waveform
from services.p_wave_detector.sta_lta import detect_sta_lta


RESULTS_DIR = (
    BASE_DIR
    / "experiments"
    / "scaling_results"
)

RESULTS_DIR.mkdir(
    parents=True,
    exist_ok=True
)

RESULT_FILE = RESULTS_DIR / "sta_lta_validation.csv"

TEST_COUNT = 100

AMPLITUDES = [
    0.05,
    0.1,
    0.2,
    0.4,
    0.6,
    0.8,
    1.0
]

EXPECTED_ONSET = 6.0


# ==========================================
# SAFE DIVISION
# ==========================================

def safe_divide(a, b):
    return a / b if b else 0.0


# ==========================================
# RUN TEST GROUP
# ==========================================

def run_test_group(
    signal_type,
    peak_amplitude
):
    results = []

    expected = signal_type == "p_wave"

    for seed in range(TEST_COUNT):

        signal = generate_waveform(
            signal_type=signal_type,
            peak_amplitude=peak_amplitude,
            seed=seed
        )

        result = detect_sta_lta(
            signal["waveform"],
            signal["sampling_rate"]
        )

        predicted = result["p_wave_detected"]

        trigger_time = result[
            "trigger_time_seconds"
        ]

        trigger_delay_ms = None

        if expected and predicted:

            trigger_delay_ms = (
                trigger_time - EXPECTED_ONSET
            ) * 1000

        results.append({
            "signal_type": signal_type,
            "peak_amplitude": (
                peak_amplitude
                if expected else 0.0
            ),
            "seed": seed,
            "actual_amplitude": signal["amplitude"],
            "expected": expected,
            "predicted": predicted,
            "correct": expected == predicted,
            "max_sta_lta_ratio": result[
                "max_sta_lta_ratio"
            ],
            "trigger_index": result[
                "trigger_index"
            ],
            "trigger_time_seconds": trigger_time,
            "trigger_delay_ms": trigger_delay_ms
        })

    return results


# ==========================================
# PRINT GROUP SUMMARY
# ==========================================

def print_group_summary(results):

    correct = sum(
        row["correct"]
        for row in results
    )

    detected = sum(
        row["predicted"]
        for row in results
    )

    ratios = [
        row["max_sta_lta_ratio"]
        for row in results
    ]

    delays = [
        row["trigger_delay_ms"]
        for row in results
        if row["trigger_delay_ms"] is not None
    ]

    print("\n----------------------------------")

    print(
        "Signal type:",
        results[0]["signal_type"]
    )

    print(
        "Peak amplitude:",
        results[0]["peak_amplitude"]
    )

    print("Total samples:", len(results))
    print("Detected:", detected)
    print("Correct:", correct)

    print(
        f"Accuracy: "
        f"{correct / len(results) * 100:.2f}%"
    )

    print(
        f"Mean max STA/LTA: "
        f"{mean(ratios):.4f}"
    )

    if delays:

        print(
            f"Mean trigger delay: "
            f"{mean(delays):.2f} ms"
        )

        print(
            f"Max trigger delay: "
            f"{max(delays):.2f} ms"
        )

        print(
            "Early triggers:",
            sum(delay < 0 for delay in delays)
        )


# ==========================================
# CONFUSION MATRIX
# ==========================================

def print_confusion_matrix(results):

    tp = sum(
        r["expected"] and r["predicted"]
        for r in results
    )

    tn = sum(
        not r["expected"] and not r["predicted"]
        for r in results
    )

    fp = sum(
        not r["expected"] and r["predicted"]
        for r in results
    )

    fn = sum(
        r["expected"] and not r["predicted"]
        for r in results
    )

    accuracy = safe_divide(
        tp + tn,
        len(results)
    )

    precision = safe_divide(
        tp,
        tp + fp
    )

    recall = safe_divide(
        tp,
        tp + fn
    )

    f1_score = safe_divide(
        2 * precision * recall,
        precision + recall
    )

    false_positive_rate = safe_divide(
        fp,
        fp + tn
    )

    false_negative_rate = safe_divide(
        fn,
        fn + tp
    )

    print("\n==================================")
    print("STA/LTA VALIDATION SUMMARY")
    print("==================================")

    print("Total samples:", len(results))

    print("TP:", tp)
    print("TN:", tn)
    print("FP:", fp)
    print("FN:", fn)

    print(f"Accuracy: {accuracy * 100:.2f}%")
    print(f"Precision: {precision * 100:.2f}%")
    print(f"Recall: {recall * 100:.2f}%")
    print(f"F1-score: {f1_score * 100:.2f}%")

    print(
        f"False Positive Rate: "
        f"{false_positive_rate * 100:.2f}%"
    )

    print(
        f"False Negative Rate: "
        f"{false_negative_rate * 100:.2f}%"
    )


# ==========================================
# SAVE RESULTS
# ==========================================

def save_results(results):

    with RESULT_FILE.open(
        "w",
        newline="",
        encoding="utf-8-sig"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=list(results[0].keys())
        )

        writer.writeheader()
        writer.writerows(results)

    print("\nSaved results:", RESULT_FILE)


# ==========================================
# MAIN
# ==========================================

def main():

    all_results = []

    noise_results = run_test_group(
        signal_type="noise",
        peak_amplitude=0.8
    )

    print_group_summary(noise_results)

    all_results.extend(noise_results)

    for amplitude in AMPLITUDES:

        results = run_test_group(
            signal_type="p_wave",
            peak_amplitude=amplitude
        )

        print_group_summary(results)

        all_results.extend(results)

    print_confusion_matrix(all_results)

    save_results(all_results)


if __name__ == "__main__":
    main()
