
import multiprocessing as mp

from concurrent.futures import ProcessPoolExecutor

if __package__:
    from .detector import detect_p_wave
else:
    from detector import detect_p_wave


# ==========================================
# PARALLEL PROCESSOR
# ==========================================

class ParallelProcessor:

    def __init__(
        self,
        mode="sequential",
        workers=2,
        start_method="spawn"
    ):

        if mode not in (
            "sequential",
            "multiprocessing"
        ):
            raise ValueError(
                "Processing mode khong hop le"
            )

        if (
            isinstance(workers, bool)
            or not isinstance(workers, int)
            or workers < 1
        ):
            raise ValueError(
                "So luong worker phai la so nguyen duong"
            )

        if start_method not in mp.get_all_start_methods():
            raise ValueError(
                "Start method khong duoc ho tro"
            )

        self.mode = mode
        self.workers = workers
        self.start_method = start_method

        self.executor = None
        self.closed = False

        # Khoi tao Process Pool mot lan
        if self.mode == "multiprocessing":

            context = mp.get_context(
                self.start_method
            )

            self.executor = ProcessPoolExecutor(
                max_workers=self.workers,
                mp_context=context
            )

    # ======================================
    # PROCESS BATCH
    # ======================================

    def process_batch(self, messages):

        if self.closed:
            raise RuntimeError(
                "ParallelProcessor da dong"
            )

        if not isinstance(messages, (list, tuple)):
            raise ValueError(
                "Batch phai la list hoac tuple"
            )

        if not messages:
            return []

        # Che do xu ly tuan tu
        if self.mode == "sequential":

            return [
                detect_p_wave(message)
                for message in messages
            ]

        # Che do xu ly song song
        # Executor.map giu thu tu ket qua
        return list(
            self.executor.map(
                detect_p_wave,
                messages,
                chunksize=1
            )
        )

    # ======================================
    # CLOSE PROCESS POOL
    # ======================================

    def close(self):

        if self.closed:
            return

        if self.executor is not None:

            self.executor.shutdown(
                wait=True,
                cancel_futures=True
            )

            self.executor = None

        self.closed = True

    # ======================================
    # CONTEXT MANAGER
    # ======================================

    def __enter__(self):

        if self.closed:
            raise RuntimeError(
                "ParallelProcessor da dong"
            )

        return self

    def __exit__(
        self,
        exc_type,
        exc_value,
        traceback
    ):

        self.close()

        return False
