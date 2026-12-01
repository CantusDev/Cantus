#ifndef CANTUS_DSP_H
#define CANTUS_DSP_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define CANTUS_DSP_ABI_VERSION 1

typedef struct CantusDspInstance CantusDspInstance;

typedef struct CantusDspVTable {
    uint32_t abi_version;
    const char* (*name)(void);
    CantusDspInstance* (*create)(const char* config_json);
    void (*process)(CantusDspInstance* inst, float* left, float* right, size_t len);
    void (*reset)(CantusDspInstance* inst);
    void (*destroy)(CantusDspInstance* inst);
} CantusDspVTable;

// Every DSP cdylib plugin must export:
// const CantusDspVTable* cantus_dsp_plugin_v1(void);

#ifdef __cplusplus
}
#endif

#endif // CANTUS_DSP_H
