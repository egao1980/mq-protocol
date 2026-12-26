(in-package #:mq-protocol)

;;; Topics map to FIFO queues. Delivery is at-least-once: poll/subscribe
;;; move a copy into inflight; ACK drops it; NACK :requeue T requeues
;;; with REDELIVERED-P T.
;;;
;;; Queue semantics: a topic with subscribers hands each subscriber a copy
;;; and keeps nothing for POLL-MESSAGES; a topic with none queues the
;;; message for poll. A NACK :REQUEUE T always goes to the pending queue.

(defstruct topic-state
  (pending nil)
  (pending-tail nil)
  (inflight (make-hash-table :test 'eql))
  (subscribers nil))

(defclass in-memory-mq-backend (mq-backend)
  ((topics :initform (make-hash-table :test 'equal)
           :accessor in-memory-mq-topics)
   (lock :initform (bt2:make-lock :name "in-memory-mq")
         :reader in-memory-mq-lock)
   (available :initform (bt2:make-condition-variable
                         :name "in-memory-mq available")
              :reader in-memory-mq-available)
   (next-tag :initform 0 :accessor in-memory-mq-next-tag))
  (:documentation
   "Thread-safe in-memory MQ. One lock guards all topic state; handlers
and conditions run outside it. Delivery tags are unique per backend."))

(defun make-in-memory-mq-backend ()
  (make-instance 'in-memory-mq-backend))

(defun use-in-memory-mq-backend ()
  (setf *mq-backend* (make-in-memory-mq-backend)))

(defmethod mq-backend-capabilities ((backend in-memory-mq-backend))
  (make-mq-capabilities
   :publish-p t
   :subscribe-p t
   :poll-p t
   :ack-p t
   :nack-p t
   :transaction-p nil
   :delivery-semantics :at-least-once))

(defmacro %with-backend-lock ((backend) &body body)
  `(bt2:with-lock-held ((in-memory-mq-lock ,backend))
     ,@body))

(defun %topic (backend destination)
  (let ((name (coerce-destination destination)))
    (or (gethash name (in-memory-mq-topics backend))
        (setf (gethash name (in-memory-mq-topics backend))
              (make-topic-state)))))

(defun %next-tag (backend)
  "Next delivery tag. Caller holds the backend lock."
  (incf (in-memory-mq-next-tag backend)))

(defun %delivery-key (message)
  (cond
    ((integerp message) message)
    ((mq-message-p message) (mq-message-delivery-tag message))
    (t (error 'mq-error
              :message (format nil "not a delivery: ~s" message)))))

(defun %enqueue (state message)
  "Append MESSAGE to the pending FIFO in O(1). Caller holds the lock."
  (let ((cell (list message)))
    (if (topic-state-pending state)
        (setf (cdr (topic-state-pending-tail state)) cell)
        (setf (topic-state-pending state) cell))
    (setf (topic-state-pending-tail state) cell))
  message)

(defun %deliveries (backend state message)
  "Inflight copies of MESSAGE for each subscriber, as (handler . copy).
Caller holds the lock; the handlers run after it is released."
  (loop for sub in (topic-state-subscribers state)
        for tag = (%next-tag backend)
        for copy = (copy-mq-message message :delivery-tag tag)
        do (setf (gethash tag (topic-state-inflight state)) copy)
        collect (cons (mq-subscription-handler sub) copy)))

(defmethod publish ((backend in-memory-mq-backend) destination message &key)
  (%with-mq-restarts
   backend
   (lambda ()
     (let* ((topic (coerce-destination destination))
            (msg (if (mq-message-p message)
                     (copy-mq-message
                      message
                      :topic (or (mq-message-topic message) topic))
                     (make-mq-message :payload message :topic topic)))
            (deliveries
              (%with-backend-lock (backend)
                (let ((state (%topic backend topic)))
                  ;; Queue semantics: subscribers get a copy each and the
                  ;; message is not also kept for poll (#7).
                  (cond ((topic-state-subscribers state)
                         (%deliveries backend state msg))
                        (t
                         (%enqueue state msg)
                         (bt2:condition-broadcast
                          (in-memory-mq-available backend))
                         '()))))))
       (loop for (handler . copy) in deliveries
             do (funcall handler copy))
       msg))))

(defmethod subscribe ((backend in-memory-mq-backend) destination handler &key)
  (check-type handler (or function symbol))
  (%with-mq-restarts
   backend
   (lambda ()
     (let ((topic (coerce-destination destination)))
       (%with-backend-lock (backend)
         (let* ((state (%topic backend topic))
                (sub (make-instance 'mq-subscription
                                    :destination topic
                                    :handler handler
                                    :tag (format nil "mem-~d"
                                                 (%next-tag backend)))))
           (setf (topic-state-subscribers state)
                 (append (topic-state-subscribers state) (list sub)))
           sub))))))

(defmethod unsubscribe ((backend in-memory-mq-backend) subscription &key)
  (check-type subscription mq-subscription)
  (%with-backend-lock (backend)
    (let ((state (gethash (mq-subscription-destination subscription)
                          (in-memory-mq-topics backend))))
      (when (and state (member subscription (topic-state-subscribers state) :test #'eq))
        (setf (topic-state-subscribers state)
              (remove subscription (topic-state-subscribers state) :test #'eq))
        t))))

(defun %wait-pending (backend state timeout)
  "Wait up to TIMEOUT seconds for STATE to have a pending message.
Caller holds the backend lock; CONDITION-WAIT releases it while waiting."
  (let ((deadline (+ (get-internal-real-time)
                     (round (* timeout internal-time-units-per-second)))))
    (loop until (topic-state-pending state)
          do (let ((remaining (/ (- deadline (get-internal-real-time))
                                 internal-time-units-per-second)))
               (when (<= remaining 0)
                 (return))
               (bt2:condition-wait (in-memory-mq-available backend)
                                   (in-memory-mq-lock backend)
                                   :timeout remaining)))))

(defmethod poll-messages ((backend in-memory-mq-backend) destination
                          &key (n 1) timeout)
  "Take up to N pending messages. With a positive TIMEOUT (seconds), wait
on a condition variable until one arrives or TIMEOUT passes."
  (check-type n (integer 1 *))
  (check-type timeout (or null (real 0)))
  (%with-mq-restarts
   backend
   (lambda ()
     (let ((topic (coerce-destination destination)))
       (%with-backend-lock (backend)
         (let ((state (%topic backend topic))
               (out '()))
           (when (and timeout (plusp timeout))
             (%wait-pending backend state timeout))
           (dotimes (i n)
             (let ((msg (pop (topic-state-pending state))))
               (unless msg
                 (return))
               (let* ((tag (%next-tag backend))
                      (copy (copy-mq-message msg :delivery-tag tag)))
                 (setf (gethash tag (topic-state-inflight state)) copy)
                 (push copy out))))
           (nreverse out)))))))

(defun %find-inflight (backend tag)
  (maphash (lambda (_name state)
             (declare (ignore _name))
             (let ((msg (gethash tag (topic-state-inflight state))))
               (when msg
                 (return-from %find-inflight (values msg state)))))
           (in-memory-mq-topics backend))
  (values nil nil))

(defmethod ack ((backend in-memory-mq-backend) message &key)
  (%with-mq-restarts
   backend
   (lambda ()
     (let* ((tag (%delivery-key message))
            (msg (%with-backend-lock (backend)
                   (multiple-value-bind (msg state) (%find-inflight backend tag)
                     (when (and msg state)
                       (remhash tag (topic-state-inflight state))
                       msg)))))
       (unless msg
         (error 'mq-error
                :backend backend
                :message (format nil "unknown delivery-tag ~s" tag)))
       msg))))

(defmethod nack ((backend in-memory-mq-backend) message &key (requeue t))
  (%with-mq-restarts
   backend
   (lambda ()
     (let* ((tag (%delivery-key message))
            (msg (%with-backend-lock (backend)
                   (multiple-value-bind (msg state) (%find-inflight backend tag)
                     (when (and msg state)
                       (remhash tag (topic-state-inflight state))
                       (when requeue
                         (%enqueue state (copy-mq-message msg
                                                          :delivery-tag nil
                                                          :redelivered-p t))
                         (bt2:condition-broadcast
                          (in-memory-mq-available backend)))
                       msg)))))
       (unless msg
         (restart-case
             (error 'mq-nack-error
                    :backend backend
                    :message-object message
                    :message (format nil "unknown delivery-tag ~s" tag))
           (use-value (value)
             :report "Use a supplied nack result"
             (return-from nack value))
           (retry ()
             :report "Retry nack"
             (return-from nack
               (nack backend message :requeue requeue)))))
       msg))))
