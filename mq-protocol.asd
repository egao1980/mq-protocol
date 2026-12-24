(defsystem "mq-protocol"
  :version "0.2.1"
  :description "CLOS message-queue protocol for cl-stack (publish / subscribe / poll / ack)"
  :author "Nikolai Matiushev"
  :license "MIT"
  :depends-on ((:version "bordeaux-threads" "0.9.4")
               (:version "encoding-protocol" "0.9.0"))
  :properties (:cl-repo
               (:ci (:with ("mq-protocol/capability"))))
  :serial t
  :pathname "src"
  :components ((:file "package")
               (:file "conditions")
               (:file "protocol")
               (:file "memory"))
  :in-order-to ((test-op (test-op "mq-protocol/tests"))))

(defsystem "mq-protocol/capability"
  :version "0.1.0"
  :description "capability-protocol :mq catalogue adapter over mq-protocol"
  :author "Nikolai Matiushev"
  :license "MIT"
  :depends-on ("mq-protocol" "capability-protocol")
  :serial t
  :pathname "src/capability"
  :components ((:file "adapter"))
  :in-order-to ((test-op (test-op "mq-protocol/tests"))))

(defsystem "mq-protocol/tests"
  :depends-on ("mq-protocol"
               "mq-protocol/capability"
               "bordeaux-threads"
               (:version "rove" "0.15.1")
               (:version "rove-fixtures" "0.1.2"))
  :pathname "tests"
  :serial t
  :components ((:file "package")
               (:file "protocol-test")
               (:file "memory-test")
               (:file "restarts-test")
               (:file "capability-test"))
  :perform (test-op (o c)
             (unless (symbol-call :rove :run c)
               (error "tests failed for ~A" (component-name c)))))
