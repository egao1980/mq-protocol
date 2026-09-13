(in-package #:mq-protocol)

;;; Topics map to FIFO queues. Delivery is at-least-once: poll/subscribe
;;; move a copy into inflight; ACK drops it; NACK :requeue T requeues
;;; with REDELIVERED-P T.

(defstruct topic-state
  (pending nil)
  (inflight (make-hash-table :test 'eql))
  (subscribers nil)
  (next-tag 0))

(defclass in-memory-mq-backend (mq-backend)
  ((topics :initform (make-hash-table :test 'equal)
           :accessor in-memory-mq-topics)))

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

(defun %topic (backend destination)
  (let ((name (coerce-destination destination)))
    (or (gethash name (in-memory-mq-topics backend))
        (setf (gethash name (in-memory-mq-topics backend))
              (make-topic-state)))))

(defun %next-tag (state)
  (incf (topic-state-next-tag state)))

(defun %delivery-key (message)
  (cond
    ((integerp message) message)
    ((mq-message-p message) (mq-message-delivery-tag message))
    (t (error 'mq-error
              :message (format nil "not a delivery: ~s" message)))))

(defun %enqueue (state message)
  (setf (topic-state-pending state)
        (append (topic-state-pending state) (list message)))
  message)

(defun %notify (state message)
  (dolist (sub (copy-list (topic-state-subscribers state)))
    (let* ((tag (%next-tag state))
           (copy (copy-mq-message message :delivery-tag tag)))
      (setf (gethash tag (topic-state-inflight state)) copy)
      (funcall (mq-subscription-handler sub) copy))))

(defmethod publish ((backend in-memory-mq-backend) destination message &key)
  (%with-mq-restarts
   backend
   (lambda ()
     (let* ((state (%topic backend destination))
            (msg (if (mq-message-p message)
                     (copy-mq-message
                      message
                      :topic (or (mq-message-topic message)
                                 (coerce-destination destination)))
                     (make-mq-message
                      :payload message
                      :topic (coerce-destination destination)))))
       (%enqueue state msg)
       (%notify state msg)
       msg))))

(defmethod subscribe ((backend in-memory-mq-backend) destination handler &key)
  (check-type handler (or function symbol))
  (%with-mq-restarts
   backend
   (lambda ()
     (let* ((state (%topic backend destination))
            (sub (make-instance 'mq-subscription
                                :destination (coerce-destination destination)
                                :handler handler
                                :tag (format nil "mem-~d"
                                             (%next-tag state)))))
       (setf (topic-state-subscribers state)
             (append (topic-state-subscribers state) (list sub)))
       sub))))

(defmethod poll-messages ((backend in-memory-mq-backend) destination
                          &key (n 1) timeout)
  (declare (ignore timeout))
  (check-type n (integer 1 *))
  (%with-mq-restarts
   backend
   (lambda ()
     (let ((state (%topic backend destination))
           (out '()))
       (dotimes (i n)
         (let ((msg (pop (topic-state-pending state))))
           (unless msg
             (return))
           (let* ((tag (%next-tag state))
                  (copy (copy-mq-message msg :delivery-tag tag)))
             (setf (gethash tag (topic-state-inflight state)) copy)
             (push copy out))))
       (nreverse out)))))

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
     (let ((tag (%delivery-key message)))
       (multiple-value-bind (msg state) (%find-inflight backend tag)
         (unless (and msg state)
           (error 'mq-error
                  :backend backend
                  :message (format nil "unknown delivery-tag ~s" tag)))
         (remhash tag (topic-state-inflight state))
         msg)))))

(defmethod nack ((backend in-memory-mq-backend) message &key (requeue t))
  (%with-mq-restarts
   backend
   (lambda ()
     (let ((tag (%delivery-key message)))
       (multiple-value-bind (msg state) (%find-inflight backend tag)
         (unless (and msg state)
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
         (remhash tag (topic-state-inflight state))
         (when requeue
           (%enqueue state (copy-mq-message msg
                                            :delivery-tag nil
                                            :redelivered-p t)))
         msg)))))
