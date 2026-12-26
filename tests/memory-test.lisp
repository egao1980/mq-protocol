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

(deftest in-memory-subscribed-topic-does-not-also-enqueue
  (testing "messages handed to subscribers are not polled again (#7)"
    (let* ((b (mq-protocol:make-in-memory-mq-backend))
           (handled 0))
      (mq-protocol:subscribe b "t"
                             (lambda (m)
                               (incf handled)
                               (mq-protocol:ack b m)))
      (dotimes (i 1000)
        (mq-protocol:publish b "t" (mq-protocol:make-mq-message :payload #(1))))
      (ok (= 1000 handled))
      (ok (null (mq-protocol:poll-messages b "t" :n 2000)))))
  (testing "a topic with no subscriber still queues for poll"
    (let ((b (mq-protocol:make-in-memory-mq-backend)))
      (mq-protocol:publish b "q" (mq-protocol:make-mq-message :payload #(2)))
      (ok (= 1 (length (mq-protocol:poll-messages b "q" :n 5))))))
  (testing "a subscriber's nack :requeue t goes to the pending queue"
    (let* ((b (mq-protocol:make-in-memory-mq-backend))
           (calls 0))
      (mq-protocol:subscribe b "r"
                             (lambda (m)
                               (incf calls)
                               (mq-protocol:nack b m :requeue t)))
      (mq-protocol:publish b "r" (mq-protocol:make-mq-message :payload #(3)))
      (ok (= 1 calls))
      (let ((again (mq-protocol:poll-messages b "r" :n 5)))
        (ok (= 1 (length again)))
        (ok (mq-protocol:mq-message-redelivered-p (first again)))))))

(deftest in-memory-unsubscribe
  (testing "the handler is no longer called, the topic queues for poll again"
    (let* ((b (mq-protocol:make-in-memory-mq-backend))
           (got '())
           (sub (mq-protocol:subscribe b "t" (lambda (m) (push m got)))))
      (mq-protocol:publish b "t" (mq-protocol:make-mq-message :payload #(1)))
      (ok (eq t (mq-protocol:unsubscribe b sub)))
      (mq-protocol:publish b "t" (mq-protocol:make-mq-message :payload #(2)))
      (ok (= 1 (length got)))
      (ok (equalp '(#(2)) (mapcar #'mq-protocol:mq-message-payload
                                  (mq-protocol:poll-messages b "t" :n 5))))
      (ok (mq-protocol:ack b (first got)) "an earlier delivery can still be acked")))
  (testing "only that subscription ends"
    (let* ((b (mq-protocol:make-in-memory-mq-backend))
           (calls '())
           (first (mq-protocol:subscribe b "t" (lambda (m) (declare (ignore m)) (push :first calls)))))
      (mq-protocol:subscribe b "t" (lambda (m) (declare (ignore m)) (push :second calls)))
      (mq-protocol:unsubscribe b first)
      (mq-protocol:publish b "t" "x")
      (ok (equal '(:second) calls))))
  (testing "NIL when the subscription is not active on the backend"
    (let* ((b (mq-protocol:make-in-memory-mq-backend))
           (sub (mq-protocol:subscribe b "t" #'identity)))
      (ok (null (mq-protocol:unsubscribe (mq-protocol:make-in-memory-mq-backend) sub)))
      (mq-protocol:unsubscribe b sub)
      (ok (null (mq-protocol:unsubscribe b sub)))))
  (testing "a handler may end its own subscription"
    (let* ((b (mq-protocol:make-in-memory-mq-backend))
           (calls 0)
           (sub nil))
      (setf sub (mq-protocol:subscribe b "t" (lambda (m)
                                               (incf calls)
                                               (mq-protocol:ack b m)
                                               (mq-protocol:unsubscribe b sub))))
      (dotimes (i 3)
        (mq-protocol:publish b "t" "x"))
      (ok (= 1 calls))
      (ok (= 2 (length (mq-protocol:poll-messages b "t" :n 5))))))
  (testing "not a subscription"
    (ok (signals (mq-protocol:unsubscribe (mq-protocol:make-in-memory-mq-backend) "t")
                 'type-error))))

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

(deftest in-memory-delivery-tags-unique-across-topics
  (let ((b (mq-protocol:make-in-memory-mq-backend)))
    (mq-protocol:publish b "a" (mq-protocol:make-mq-message :payload #(1)))
    (mq-protocol:publish b "b" (mq-protocol:make-mq-message :payload #(2)))
    (let ((ma (first (mq-protocol:poll-messages b "a")))
          (mb (first (mq-protocol:poll-messages b "b"))))
      (ok (/= (mq-protocol:mq-message-delivery-tag ma)
              (mq-protocol:mq-message-delivery-tag mb)))
      (ok (equalp #(2) (mq-protocol:mq-message-payload (mq-protocol:ack b mb))))
      (ok (equalp #(1) (mq-protocol:mq-message-payload (mq-protocol:ack b ma)))))))

(deftest in-memory-poll-timeout-waits
  (let* ((b (mq-protocol:make-in-memory-mq-backend))
         (start (get-internal-real-time))
         (producer (bt2:make-thread
                    (lambda ()
                      (sleep 0.1)
                      (mq-protocol:publish b "w" "late"))
                    :name "mq late producer"))
         (got (mq-protocol:poll-messages b "w" :timeout 5))
         (elapsed (/ (- (get-internal-real-time) start)
                     internal-time-units-per-second)))
    (bt2:join-thread producer)
    (ok (= 1 (length got)))
    (ok (< elapsed 4))
    (testing "empty queue returns after the timeout"
      (ok (null (mq-protocol:poll-messages b "w" :timeout 0.05))))))

(deftest in-memory-concurrent-publish-consume
  (let* ((b (mq-protocol:make-in-memory-mq-backend))
         (producers 8)
         (per-producer 500)
         (total (* producers per-producer))
         (seen (make-hash-table :test 'equal))
         (lock (bt2:make-lock :name "test seen"))
         (errors '())
         (received 0)
         (deadline (+ (get-internal-real-time)
                      (* 30 internal-time-units-per-second))))
    (flet ((guard (fn)
             (lambda ()
               (handler-case (funcall fn)
                 (error (e)
                   (bt2:with-lock-held (lock) (push e errors)))))))
      (let ((threads
              (append
               (loop for i below producers
                     collect (let ((i i))
                               (bt2:make-thread
                                (guard
                                 (lambda ()
                                   (dotimes (j per-producer)
                                     (mq-protocol:publish
                                      b "load"
                                      (mq-protocol:make-mq-message
                                       :key (format nil "~d/~d" i j)
                                       :payload (format nil "~d/~d" i j))))))
                                :name "mq producer")))
               (loop repeat 4
                     collect (bt2:make-thread
                              (guard
                               (lambda ()
                                 (loop
                                   (when (or (bt2:with-lock-held (lock)
                                               (>= received total))
                                             (> (get-internal-real-time) deadline))
                                     (return))
                                   (dolist (m (mq-protocol:poll-messages
                                               b "load" :n 16 :timeout 0.05))
                                     (mq-protocol:ack b m)
                                     (bt2:with-lock-held (lock)
                                       (incf received)
                                       (incf (gethash (mq-protocol:mq-message-key m)
                                                      seen 0)))))))
                              :name "mq consumer")))))
        (mapc #'bt2:join-thread threads)))
    (ok (null errors))
    (ok (= total received))
    (ok (= total (hash-table-count seen)))
    (ok (loop for v being the hash-values of seen always (= v 1)))
    (ok (null (mq-protocol:poll-messages b "load")))))

(deftest coerce-octets-utf-8
  (let ((m (mq-protocol:make-mq-message :payload "héllo ✓")))
    (ok (equalp #(104 195 169 108 108 111 32 226 156 147)
                (mq-protocol:mq-message-payload m)))
    (ok (equal "héllo ✓"
               (stack-encoding:decode (mq-protocol:mq-message-payload m)))))
  (testing "octets pass through unchanged"
    (let ((v (make-array 3 :element-type '(unsigned-byte 8)
                           :initial-contents '(0 200 255))))
      (ok (eq v (mq-protocol::coerce-octets v)))
      (ok (equalp v (mq-protocol:mq-message-payload
                     (mq-protocol:make-mq-message :payload v))))))
  (testing ":encoding picks another charset"
    (ok (equalp #(233)
                (mq-protocol:mq-message-payload
                 (mq-protocol:make-mq-message :payload "é"
                                              :encoding :iso-8859-1))))))
