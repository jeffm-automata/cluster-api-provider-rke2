# Enables restore in ONE namespace: the controller may work there, and one user may request restores there.
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata: {name: e3p-restore-controller, namespace: @NS@, labels: {e3p/task: RESTORE}}
roleRef: {apiGroup: rbac.authorization.k8s.io, kind: ClusterRole, name: e3p-restore-controller-namespace}
subjects: [{kind: ServiceAccount, name: etcd-restore-controller, namespace: e3p-restore-system}]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata: {name: e3p-restore-requester-@USER@, namespace: @NS@, labels: {e3p/task: RESTORE}}
roleRef: {apiGroup: rbac.authorization.k8s.io, kind: ClusterRole, name: e3p-restore-requester}
subjects: [{apiGroup: rbac.authorization.k8s.io, kind: User, name: @USER@}]
