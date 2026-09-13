(in-package #:mq-protocol/tests)

(deftest in-memory-publish-poll-ack
  (let ((b (mq-protocol:make-in-memory-mq-backend)))
    (mq-protocol:publish b "orders"
                         (mq-protocol:make-mq-message :key "1" :payload "hi"))
    (let ((msgs (mq-protocol:poll-messages b "orders")))
      (ok (= 1 (length msgs)))
      (let ((m (first msgs)))
        (ok (equalp #(104 105) (mq-protocol:mq-message-payload m)))
        (ok (equal "1" (mq-protocol:mq-message-key m)))
        (ok (integerp (mq-protocol:mq-message-delivery-tag m)))
        (ok (mq-protocol:ack b m))
        (ok (null (mq-protocol:poll-messages b "orders")))))))

(deftest in-memory-subscribe-push
  (let* ((b (mq-protocol:make-in-memory-mq-backend))
         (got nil)
         (sub (mq-protocol:subscribe b "t" (lambda (m) (push m got)))))
    (ok (mq-protocol:mq-subscription-p sub))
    (mq-protocol:publish b "t" (mq-protocol:make-mq-message :payload #(9)))
    (ok (= 1 (length got)))
    (ok (equalp #(9) (mq-protocol:mq-message-payload (first got))))
    (ok (mq-protocol:ack b (first got)))))

(deftest in-memory-nack-requeue
  (let ((b (mq-protocol:make-in-memory-mq-backend)))
    (mq-protocol:publish b "q" (mq-protocol:make-mq-message :payload #(1)))
    (let ((m (first (mq-protocol:poll-messages b "q"))))
      (mq-protocol:nack b m :requeue t)
      (let ((again (first (mq-protocol:poll-messages b "q"))))
        (ok (mq-protocol:mq-message-redelivered-p again))
        (ok (equalp #(1) (mq-protocol:mq-message-payload again)))
        (mq-protocol:ack b again)))))

(deftest in-memory-nack-drop
  (let ((b (mq-protocol:make-in-memory-mq-backend)))
    (mq-protocol:publish b "q" (mq-protocol:make-mq-message :payload #(2)))
    (mq-protocol:nack b (first (mq-protocol:poll-messages b "q")) :requeue nil)
    (ok (null (mq-protocol:poll-messages b "q")))))

(deftest in-memory-poll-n
  (let ((b (mq-protocol:make-in-memory-mq-backend)))
    (mq-protocol:publish b "q" (mq-protocol:make-mq-message :payload #(1)))
    (mq-protocol:publish b "q" (mq-protocol:make-mq-message :payload #(2)))
    (mq-protocol:publish b "q" (mq-protocol:make-mq-message :payload #(3)))
    (let ((got (mq-protocol:poll-messages b "q" :n 2)))
      (ok (= 2 (length got)))
      (ok (equalp #(1) (mq-protocol:mq-message-payload (first got))))
      (ok (equalp #(2) (mq-protocol:mq-message-payload (second got)))))))

(deftest in-memory-capabilities
  (let ((caps (mq-protocol:mq-backend-capabilities
               (mq-protocol:make-in-memory-mq-backend))))
    (ok (eq :at-least-once (mq-protocol:mq-capability-delivery-semantics caps)))
    (ok (mq-protocol:mq-capability-supported-p caps :publish))
    (ng (mq-protocol:mq-capability-supported-p caps :transaction))))

(deftest in-memory-unknown-ack
  (let ((b (mq-protocol:make-in-memory-mq-backend)))
    (ok (signals (mq-protocol:ack b 99) 'mq-protocol:mq-error))))

(deftest in-memory-unknown-nack
  (let ((b (mq-protocol:make-in-memory-mq-backend)))
    (ok (signals (mq-protocol:nack b 99) 'mq-protocol:mq-nack-error))))
