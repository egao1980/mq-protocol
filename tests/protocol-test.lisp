(in-package #:mq-protocol/tests)

(deftest make-message-coerces-payload
  (let ((m (mq-protocol:make-mq-message :key "k" :payload "hi"
                                        :headers '(:a 1)
                                        :exchange "ex" :topic "t")))
    (ok (mq-protocol:mq-message-p m))
    (ok (equal "k" (mq-protocol:mq-message-key m)))
    (ok (equalp #(104 105) (mq-protocol:mq-message-payload m)))
    (ok (equal '(:a 1) (mq-protocol:mq-message-headers m)))
    (ok (equal "ex" (mq-protocol:mq-message-exchange m)))
    (ok (equal "t" (mq-protocol:mq-message-topic m)))))

(deftest capabilities-class
  (let ((caps (mq-protocol:make-mq-capabilities)))
    (ok (mq-protocol:mq-capabilities-p caps))
    (ok (mq-protocol:mq-capability-supported-p caps :publish))
    (ok (mq-protocol:mq-capability-supported-p caps :subscribe))
    (ok (mq-protocol:mq-capability-supported-p caps :ack))
    (ok (mq-protocol:mq-capability-supported-p caps :at-least-once))
    (ng (mq-protocol:mq-capability-supported-p caps :transaction))
    (ng (mq-protocol:mq-capability-supported-p caps :exactly-once))))

(deftest capabilities-reject-unknown-semantics
  (ok (signals (mq-protocol:make-mq-capabilities :delivery-semantics :maybe)
               'mq-protocol:mq-error)))

(deftest missing-backend-signals
  (let ((mq-protocol:*mq-backend* nil))
    (ok (signals (mq-protocol:publish nil "t"
                                     (mq-protocol:make-mq-message :payload #(1)))
                 'mq-protocol:mq-error))))

(deftest transaction-default-unsupported
  (let ((b (mq-protocol:make-in-memory-mq-backend)))
    (ok (signals (mq-protocol:begin-mq-transaction b)
                 'mq-protocol:mq-error))
    (ok (signals (mq-protocol:with-mq-transaction (b) 1)
                 'mq-protocol:mq-error))))
