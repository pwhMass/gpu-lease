# 安装路径：/etc/profile.d/gpu-lease-env.sh
# 作用：自动同步本机 /run/gpu-leases/$USER.env 中的 CUDA_VISIBLE_DEVICES，
# 即使已打开交互式终端，每次回车前也能毫秒级无感刷新当前获批的 GPU 列表。

_gpu_lease_sync_env() {
    local env_file="/run/gpu-leases/${USER}.env"
    if [ -r "$env_file" ]; then
        # shellcheck disable=SC1090
        source "$env_file"
    fi
}

_gpu_lease_sync_env

if [ -n "${BASH_VERSION:-}" ]; then
    case ";${PROMPT_COMMAND:-};" in
        *";_gpu_lease_sync_env;"*) ;;
        *) PROMPT_COMMAND="_gpu_lease_sync_env${PROMPT_COMMAND:+;$PROMPT_COMMAND}" ;;
    esac
fi
