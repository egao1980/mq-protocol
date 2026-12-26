(in-package #:mq-protocol)

;;; CLOS MQ protocol. Delivery semantics live on MQ-CAPABILITIES and,
;;; when loaded, on the capability-protocol :mq catalogue — not a flag blob.

(deftype octet-vector ()
  '(vector (unsigned-byte 8)))

(defun coerce-octets (payload &key (encoding :utf-8))
  "Coerce PAYLOAD to a vector of (unsigned-byte 8).
Strings are encoded with ENCODING (an encoding-protocol :text charset,
UTF-8 by default). Octet vectors pass through."
  (etypecase payload
    (null (make-array 0 :element-type '(unsigned-byte 8)))
    ((vector (unsigned-byte 8))
     (coerce payload '(simple-array (unsigned-byte 8) (*))))
    (string
     (coerce (stack-encoding:encode payload :encoding encoding)
             '(simple-array (unsigned-byte 8) (*))))
    (sequence
     (map '(simple-array (unsigned-byte 8) (*))
          (lambda (b)
            (check-type b (unsigned-byte 8))
            b)
          payload))))

(defun coerce-destination (destination)
  (etypecase destination
    (string destination)
    (symbol (string-downcase (symbol-name destination)))
    (pathname (namestring destination))))

(defclass mq-message ()
  ((key :initarg :key :accessor mq-message-key :initform nil)
   (payload :initarg :payload :accessor mq-message-payload
            :initform (make-array 0 :element-type '(unsigned-byte 8)))
   (headers :initarg :headers :accessor mq-message-headers :initform nil)
   (delivery-tag :initarg :delivery-tag :accessor mq-message-delivery-tag
                 :initform nil)
   (redelivered-p :initarg :redelivered-p :accessor mq-message-redelivered-p
                  :initform nil)
   (exchange :initarg :exchange :accessor mq-message-exchange :initform nil)
   (topic :initarg :topic :accessor mq-message-topic :initform nil))
  (:documentation
   "One MQ payload. HEADERS is a plist or alist. Delivery info is
DELIVERY-TAG / REDELIVERED-P / EXCHANGE / TOPIC."))

(defun mq-message-p (object)
  (typep object 'mq-message))

(defun make-mq-message (&key key payload headers delivery-tag redelivered-p
                          exchange topic (encoding :utf-8))
  "Make an MQ-MESSAGE. A string PAYLOAD is encoded with ENCODING (UTF-8)."
  (make-instance 'mq-message
                 :key key
                 :payload (coerce-octets payload :encoding encoding)
                 :headers headers
                 :delivery-tag delivery-tag
                 :redelivered-p redelivered-p
                 :exchange exchange
                 :topic topic))

(defun copy-mq-message (message &key (key nil key-p)
                                  (payload nil payload-p)
                                  (headers nil headers-p)
                                  (delivery-tag nil delivery-tag-p)
                                  (redelivered-p nil redelivered-p-p)
                                  (exchange nil exchange-p)
                                  (topic nil topic-p))
  (make-mq-message
   :key (if key-p key (mq-message-key message))
   :payload (if payload-p payload (copy-seq (mq-message-payload message)))
   :headers (if headers-p headers (copy-tree (mq-message-headers message)))
   :delivery-tag (if delivery-tag-p delivery-tag (mq-message-delivery-tag message))
   :redelivered-p (if redelivered-p-p redelivered-p (mq-message-redelivered-p message))
   :exchange (if exchange-p exchange (mq-message-exchange message))
   :topic (if topic-p topic (mq-message-topic message))))

(defclass mq-capabilities ()
  ((publish-p :initarg :publish-p :reader mq-capability-publish-p :initform t)
   (subscribe-p :initarg :subscribe-p :reader mq-capability-subscribe-p :initform t)
   (poll-p :initarg :poll-p :reader mq-capability-poll-p :initform t)
   (ack-p :initarg :ack-p :reader mq-capability-ack-p :initform t)
   (nack-p :initarg :nack-p :reader mq-capability-nack-p :initform t)
   (transaction-p :initarg :transaction-p :reader mq-capability-transaction-p
                  :initform nil)
   (delivery-semantics :initarg :delivery-semantics
                       :reader mq-capability-delivery-semantics
                       :initform :at-least-once))
  (:documentation
   "Per-backend MQ surface. Presence of ops + delivery semantics
(:at-least-once / :at-most-once / :exactly-once). The :mq catalogue
mirrors these as capability-supported-p features."))

(defun mq-capabilities-p (object)
  (typep object 'mq-capabilities))

(defun make-mq-capabilities (&key (publish-p t) (subscribe-p t) (poll-p t)
                               (ack-p t) (nack-p t) transaction-p
                               (delivery-semantics :at-least-once))
  (unless (member delivery-semantics
                  '(:at-least-once :at-most-once :exactly-once))
    (error 'mq-error
           :message (format nil "unknown delivery semantics ~s"
                            delivery-semantics)))
  (make-instance 'mq-capabilities
                 :publish-p publish-p
                 :subscribe-p subscribe-p
                 :poll-p poll-p
                 :ack-p ack-p
                 :nack-p nack-p
                 :transaction-p transaction-p
                 :delivery-semantics delivery-semantics))

(defun mq-capability-supported-p (caps feature)
  "Is FEATURE advertised on CAPS? FEATURE is an :mq catalogue name."
  (check-type caps mq-capabilities)
  (ecase feature
    (:publish (and (mq-capability-publish-p caps) t))
    (:subscribe (and (mq-capability-subscribe-p caps) t))
    (:poll (and (mq-capability-poll-p caps) t))
    (:ack (and (mq-capability-ack-p caps) t))
    (:nack (and (mq-capability-nack-p caps) t))
    (:transaction (and (mq-capability-transaction-p caps) t))
    (:at-least-once (eq :at-least-once (mq-capability-delivery-semantics caps)))
    (:at-most-once (eq :at-most-once (mq-capability-delivery-semantics caps)))
    (:exactly-once (eq :exactly-once (mq-capability-delivery-semantics caps)))))

(defclass mq-backend () ())

(defvar *mq-backend* nil)

(defun %ensure-backend (&optional (backend *mq-backend*))
  (or backend
      (restart-case
          (error 'mq-error
                 :message "*mq-backend* is nil — call MAKE-IN-MEMORY-MQ-BACKEND")
        (use-value (supplied)
          :report "Use a supplied MQ backend"
          :interactive (lambda ()
                         (format *query-io* "MQ backend: ")
                         (force-output *query-io*)
                         (list (read *query-io*)))
          supplied))))

(defgeneric mq-backend-capabilities (backend)
  (:documentation "MQ-CAPABILITIES advertised by BACKEND.")
  (:method ((backend mq-backend))
    (make-mq-capabilities)))

(defclass mq-subscription ()
  ((destination :initarg :destination :reader mq-subscription-destination)
   (handler :initarg :handler :reader mq-subscription-handler)
   (tag :initarg :tag :reader mq-subscription-tag :initform nil)))

(defun mq-subscription-p (object)
  (typep object 'mq-subscription))

(defun %with-mq-restarts (backend thunk)
  (declare (ignore backend))
  (tagbody
   :retry
     (return-from %with-mq-restarts
       (restart-case (funcall thunk)
         (retry ()
           :report "Retry the MQ operation"
           (go :retry))
         (use-value (value)
           :report "Use a supplied value instead"
           :interactive (lambda ()
                          (format *query-io* "Value: ")
                          (force-output *query-io*)
                          (list (read *query-io*)))
           value)))))

(defgeneric publish (backend destination message &key)
  (:documentation "Publish MESSAGE to DESTINATION (topic / exchange+routing-key)."))

(defgeneric subscribe (backend destination handler &key)
  (:documentation "Push-subscribe HANDLER (fn of one MQ-MESSAGE) on DESTINATION."))

(defgeneric unsubscribe (backend subscription &key)
  (:documentation "Cancel SUBSCRIPTION, the MQ-SUBSCRIPTION that SUBSCRIBE on BACKEND returned.
Its handler gets no message published after this returns; a delivery that
another thread is already handing over may still reach it. Messages delivered
before stay to be acked or nacked. → true, or NIL when SUBSCRIPTION is not
active on BACKEND (cancelled before, or another backend's). A backend
without it signals MQ-ERROR with restarts USE-VALUE and RETRY."))

(defgeneric poll-messages (backend destination &key n timeout)
  (:documentation "Pull up to N messages from DESTINATION. TIMEOUT is seconds or NIL."))

(defgeneric ack (backend message &key)
  (:documentation "Acknowledge MESSAGE (or a delivery-tag integer)."))

(defgeneric nack (backend message &key requeue)
  (:documentation "Negative-acknowledge MESSAGE. REQUEUE T puts it back."))

(defgeneric begin-mq-transaction (backend)
  (:documentation "Begin a broker transaction. Default signals unsupported."))

(defgeneric commit-mq-transaction (backend)
  (:documentation "Commit a broker transaction. Default signals unsupported."))

(defgeneric rollback-mq-transaction (backend)
  (:documentation "Roll back a broker transaction. Default signals unsupported."))

(defmethod publish ((backend null) destination message &key)
  (publish (%ensure-backend backend) destination message))

(defmethod subscribe ((backend null) destination handler &key)
  (subscribe (%ensure-backend backend) destination handler))

(defmethod unsubscribe ((backend null) subscription &key)
  (unsubscribe (%ensure-backend backend) subscription))

(defmethod unsubscribe ((backend mq-backend) subscription &key)
  (declare (ignore subscription))
  (%with-mq-restarts
   backend
   (lambda ()
     (error 'mq-error :backend backend :message "unsubscribe unsupported"))))

(defmethod poll-messages ((backend null) destination &key (n 1) timeout)
  (poll-messages (%ensure-backend backend) destination :n n :timeout timeout))

(defmethod ack ((backend null) message &key)
  (ack (%ensure-backend backend) message))

(defmethod nack ((backend null) message &key (requeue t))
  (nack (%ensure-backend backend) message :requeue requeue))

(defmethod begin-mq-transaction ((backend null))
  (begin-mq-transaction (%ensure-backend backend)))

(defmethod commit-mq-transaction ((backend null))
  (commit-mq-transaction (%ensure-backend backend)))

(defmethod rollback-mq-transaction ((backend null))
  (rollback-mq-transaction (%ensure-backend backend)))

(defun %unsupported-tx (backend)
  (restart-case
      (error 'mq-error
             :backend backend
             :message "transactions unsupported")
    (use-value (value)
      :report "Use a supplied transaction handle"
      value)
    (retry ()
      :report "Retry begin/commit/rollback"
      (%unsupported-tx backend))))

(defmethod begin-mq-transaction ((backend mq-backend))
  (%unsupported-tx backend))

(defmethod commit-mq-transaction ((backend mq-backend))
  (%unsupported-tx backend))

(defmethod rollback-mq-transaction ((backend mq-backend))
  (%unsupported-tx backend))

(defmacro with-mq-transaction ((&optional (backend '*mq-backend*)) &body body)
  "Run BODY inside a broker transaction. Default backend methods signal
MQ-ERROR (transactions unsupported) with USE-VALUE / RETRY."
  (let ((b (gensym "BACKEND"))
        (ok (gensym "OK")))
    `(let ((,b ,backend)
           (,ok nil))
       (begin-mq-transaction ,b)
       (unwind-protect
            (multiple-value-prog1 (progn ,@body)
              (setf ,ok t))
         (if ,ok
             (commit-mq-transaction ,b)
             (handler-case (rollback-mq-transaction ,b)
               (mq-error () nil)))))))
