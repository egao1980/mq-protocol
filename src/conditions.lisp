(in-package #:mq-protocol)

(define-condition mq-error (error)
  ((message :initarg :message :reader mq-error-message :initform nil)
   (backend :initarg :backend :reader mq-error-backend :initform nil))
  (:report (lambda (c s)
             (format s "mq error~@[: ~a~]" (mq-error-message c)))))

(define-condition mq-connection-error (mq-error)
  ()
  (:report (lambda (c s)
             (format s "mq connection error~@[: ~a~]" (mq-error-message c)))))

(define-condition mq-nack-error (mq-error)
  ((message-object :initarg :message-object :reader mq-nack-error-message-object
                   :initform nil))
  (:report (lambda (c s)
             (format s "mq nack error~@[: ~a~]" (mq-error-message c)))))
