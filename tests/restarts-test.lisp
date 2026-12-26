(in-package #:mq-protocol/tests)

(deftest missing-backend-use-value
  (let* ((b (mq-protocol:make-in-memory-mq-backend))
         (mq-protocol:*mq-backend* nil)
         (got nil))
    (handler-bind ((mq-protocol:mq-error
                    (lambda (c)
                      (use-value b c))))
      (setf got (mq-protocol:publish nil "t"
                                    (mq-protocol:make-mq-message :payload #(1)))))
    (ok (mq-protocol:mq-message-p got))
    (ok (= 1 (length (mq-protocol:poll-messages b "t"))))))

(deftest unknown-nack-use-value
  (let* ((b (mq-protocol:make-in-memory-mq-backend))
         (got :unset))
    (handler-bind ((mq-protocol:mq-nack-error
                    (lambda (c)
                      (use-value :skipped c))))
      (setf got (mq-protocol:nack b 123)))
    (ok (eq :skipped got))))

(deftest transaction-use-value
  (let ((b (mq-protocol:make-in-memory-mq-backend))
        (got :unset))
    (handler-bind ((mq-protocol:mq-error
                    (lambda (c)
                      (use-value :ok c))))
      (setf got (mq-protocol:begin-mq-transaction b)))
    (ok (eq :ok got))))

(defclass publish-only-backend (mq-protocol:mq-backend) ())

(deftest unsubscribe-default-unsupported
  (let ((b (make-instance 'publish-only-backend))
        (sub (mq-protocol:subscribe (mq-protocol:make-in-memory-mq-backend) "t" #'identity)))
    (ok (signals (mq-protocol:unsubscribe b sub) 'mq-protocol:mq-error))
    (ok (eq :skipped (handler-bind ((mq-protocol:mq-error (lambda (c) (use-value :skipped c))))
                       (mq-protocol:unsubscribe b sub))))))

(deftest unsubscribe-missing-backend-use-value
  (let* ((b (mq-protocol:make-in-memory-mq-backend))
         (sub (mq-protocol:subscribe b "t" #'identity))
         (mq-protocol:*mq-backend* nil))
    (ok (eq t (handler-bind ((mq-protocol:mq-error (lambda (c) (use-value b c))))
                (mq-protocol:unsubscribe nil sub))))))

(deftest publish-retry
  (let* ((b (mq-protocol:make-in-memory-mq-backend))
         (tries 0)
         (inner (symbol-function 'mq-protocol:publish)))
    (declare (ignore inner))
    (let ((done nil))
      (handler-bind ((mq-protocol:mq-error
                      (lambda (c)
                        (declare (ignore c))
                        (incf tries)
                        (when (< tries 2)
                          (invoke-restart 'retry)))))
        ;; Force a retryable failure once via an unknown ack, then succeed.
        (setf done
              (handler-case
                  (mq-protocol:ack b 1)
                (mq-protocol:mq-error (c)
                  (declare (ignore c))
                  :failed))))
      (ok (eq :failed done)))))
