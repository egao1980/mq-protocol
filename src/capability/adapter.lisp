(in-package #:mq-protocol)

;;; :mq catalogue vocabulary. Presence of a registered instance is the
;;; feature (capability-supported-p), not a parallel flag object.

(capability-protocol:defcapability :publish
    "Publish a message to a destination.")

(capability-protocol:defcapability :subscribe
    "Push-subscribe a handler on a destination, and unsubscribe it.")

(capability-protocol:defcapability :poll
    "Pull messages from a destination.")

(capability-protocol:defcapability :ack
    "Acknowledge a delivered message.")

(capability-protocol:defcapability :nack
    "Negative-acknowledge a delivered message.")

(capability-protocol:defcapability :transaction
    "Broker transactions (with-mq-transaction).")

(capability-protocol:defcapability :at-least-once
    "At-least-once delivery.")

(capability-protocol:defcapability :at-most-once
    "At-most-once delivery.")

(capability-protocol:defcapability :exactly-once
    "Exactly-once delivery.")

(capability-protocol:defcatalogue :mq
    "Message-queue operations and delivery semantics."
  :publish :subscribe :poll :ack :nack :transaction
  :at-least-once :at-most-once :exactly-once)

(defclass mq-adapter (capability-protocol:capability)
  ((backend :initarg :backend :accessor mq-adapter-backend :initform nil))
  (:default-initargs :name :publish :description "mq adapter")
  (:documentation "Optional host wrapper; :mq features are the registered ops."))

(defun make-mq-adapter (&key backend (feature :publish))
  (declare (ignore backend))
  (%make-feature-cap feature))

(defparameter +mq-op-features+
  '(:publish :subscribe :poll :ack :nack :transaction))

(defparameter +mq-delivery-features+
  '(:at-least-once :at-most-once :exactly-once))

(defun %feature-class (feature)
  (ecase feature
    (:publish 'publish-capability)
    (:subscribe 'subscribe-capability)
    (:poll 'poll-capability)
    (:ack 'ack-capability)
    (:nack 'nack-capability)
    (:transaction 'transaction-capability)
    (:at-least-once 'at-least-once-capability)
    (:at-most-once 'at-most-once-capability)
    (:exactly-once 'exactly-once-capability)))

(defun %make-feature-cap (feature)
  (make-instance (%feature-class feature)))

(defun make-mq-catalogue (&optional backend)
  "Live :mq catalogue with the features BACKEND (or its capabilities) supports."
  (let* ((backend (or backend *mq-backend*))
         (caps (if backend
                   (mq-backend-capabilities backend)
                   (make-mq-capabilities)))
         (cat (capability-protocol:make-catalogue :mq)))
    (dolist (feature +mq-op-features+)
      (when (mq-capability-supported-p caps feature)
        (capability-protocol:register-capability
         cat (%make-feature-cap feature))))
    (dolist (feature +mq-delivery-features+)
      (when (mq-capability-supported-p caps feature)
        (capability-protocol:register-capability
         cat (%make-feature-cap feature))))
    cat))

(defun register-mq-backend (host &optional backend)
  "Register BACKEND's :mq features on HOST (catalogue or blackboard)."
  (let ((cat (make-mq-catalogue backend)))
    (dolist (row (capability-protocol:list-capabilities cat))
      (let ((name (getf row :name)))
        (capability-protocol:register-capability
         host (capability-protocol:get-capability cat name))))
    cat))
