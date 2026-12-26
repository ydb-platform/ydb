import os.path as P

from devtools.yamaker.fileutil import subcopy
from devtools.yamaker.modules import Linkable, Switch
from devtools.yamaker.project import NixProject

CRYPTO_C_SRCS = [
    "crypto/bn/bn_asm.c",
    "crypto/aes/aes_core.c",
    "crypto/whrlpool/wp_block.c",
    "crypto/aes/aes_cbc.c",
    "crypto/armcap.c",
    "crypto/rc4/rc4_enc.c",
    "crypto/rc4/rc4_skey.c",
    "crypto/camellia/cmll_cbc.c",
    "crypto/camellia/camellia.c",
]


ARM64_ASM_SRCS = [
    "crypto/aes/aesv8-armx.S",
    "crypto/aes/bsaes-armv8.S",
    "crypto/aes/vpaes-armv8.S",
    "crypto/arm64cpuid.S",
    "crypto/bn/armv8-mont.S",
    "crypto/chacha/chacha-armv8-sve.S",
    "crypto/chacha/chacha-armv8.S",
    "crypto/ec/ecp_nistz256-armv8.S",
    "crypto/ec/ecp_sm2p256-armv8.S",
    "crypto/md5/md5-aarch64.S",
    "crypto/modes/aes-gcm-armv8-unroll8_64.S",
    "crypto/modes/aes-gcm-armv8_64.S",
    "crypto/modes/ghashv8-armx.S",
    "crypto/poly1305/poly1305-armv8.S",
    "crypto/sha/keccak1600-armv8.S",
    "crypto/sha/sha1-armv8.S",
    "crypto/sm3/sm3-armv8.S",
    "crypto/sm4/sm4-armv8.S",
    "crypto/sm4/vpsm4-armv8.S",
    "crypto/sm4/vpsm4_ex-armv8.S",
]

DARWIN_ARM64_SM2_SRCS = [
    "crypto/ec/ecp_sm2p256.c",
    "crypto/ec/ecp_sm2p256_table.c",
]

DARWIN_ARM64_CFLAGS = [
    "-DOPENSSL_NO_AFALGENG",
    "-DOPENSSL_NO_KTLS",
    "-DOPENSSL_SYS_MACOSX=1",
]

DARWIN_ARM64_ASM_CFLAGS = [
    "-DBSAES_ASM",
    "-DECP_NISTZ256_ASM",
    "-DECP_SM2P256_ASM",
    "-DKECCAK1600_ASM",
    "-DMD5_ASM",
    "-DOPENSSL_BN_ASM_MONT",
    "-DOPENSSL_CPUID_OBJ",
    "-DOPENSSL_SM3_ASM",
    "-DPOLY1305_ASM",
    "-DSHA1_ASM",
    "-DSHA256_ASM",
    "-DSHA512_ASM",
    "-DSM4_ASM",
    "-DVPAES_ASM",
    "-DVPSM4_ASM",
]


def is_platform_cflag(flag):
    define = flag.partition("=")[0]
    return (
        define.endswith("_ASM")
        or define.startswith("-DOPENSSL_BN_ASM_")
        or define in {"-DOPENSSL_CPUID_OBJ", "-DOPENSSL_IA32_SSE2", "-DOPENSSL_USE_NODELETE"}
    )


def post_install(self):
    subcopy(self.dstdir, P.join(self.dstdir, "asm/linux"), ["**/*.s"], move=True)
    with self.yamakes["crypto"] as m:
        x86_asm_cflags = [
            "-DAES_ASM",
            "-DGHASH_ASM",
            "-DOPENSSL_BN_ASM_GF2m",
            "-DOPENSSL_BN_ASM_MONT5",
            "-DPADLOCK_ASM",
            "-DX25519_ASM",
            "-DSHA256_ASM",
            "-DSHA512_ASM",
        ]
        m.CFLAGS = [flag for flag in m.CFLAGS if flag not in x86_asm_cflags]

        x86_asm = {src for src in m.SRCS if src.endswith(".s")}
        m.SRCS -= x86_asm
        arm64_c_sources = {P.relpath(src, "crypto") for src in CRYPTO_C_SRCS}
        darwin_arm64_asm = ARM64_ASM_SRCS + [
            "crypto/sha/sha256-armv8.S",
            "crypto/sha/sha512-armv8.S",
        ]
        m.after(
            "SRCS",
            Switch(
                [
                    (
                        "OS_LINUX AND ARCH_AARCH64",
                        Linkable(SRCS={"../asm-kept/aarch64/" + src for src in ARM64_ASM_SRCS} | arm64_c_sources),
                    ),
                    (
                        "OS_LINUX AND ARCH_X86_64",
                        Linkable(
                            SRCS={"../asm/linux/" + src for src in x86_asm} | {"bn/asm/x86_64-gcc.c"},
                            CFLAGS=x86_asm_cflags,
                        ),
                    ),
                    (
                        "OS_DARWIN AND ARCH_AARCH64",
                        Linkable(
                            SRCS={"../asm-kept/darwin-arm64/" + src for src in darwin_arm64_asm}
                            | arm64_c_sources
                            | {P.relpath(src, "crypto") for src in DARWIN_ARM64_SM2_SRCS},
                            CFLAGS=DARWIN_ARM64_ASM_CFLAGS,
                        ),
                    ),
                ]
            ),
        )
        # Shorten paths.
        m.SRCDIR = []
        m.SRCS = {P.relpath(src, "crypto") for src in m.SRCS}
        m.SRCS.add("../providers/implementations/rands/seeding/rand_cpu_arm64.c")
        m.SRCS -= {"dso/dso_dlfcn.c", "rand/rand_vms.c", "bn/asm/x86_64-gcc.c", "../engines/e_afalg.c"}

        # Add suppression for ubsan, see also https://github.com/openssl/openssl/issues/22896
        m.after("NO_RUNTIME", "SUPPRESSIONS(ubsan.supp)")
        m.PEERDIR.add("library/cpp/sanitizer/include")
        m.CFLAGS.extend(["-DDSO_NONE", "-DAESNI_ASM"])

    self.yamakes["apps"].PEERDIR.add("library/cpp/sanitizer/include")
    self.yamakes["."].SRCS.discard("ssl/record/methods/ktls_meth.c")
    for module, platform_sources in (
        (".", ["ssl/record/methods/ktls_meth.c"]),
        ("crypto", ["../engines/e_afalg.c"]),
        ("apps", []),
    ):
        with self.yamakes[module] as m:
            platform_flags = sorted(flag for flag in m.CFLAGS if is_platform_cflag(flag))
            m.CFLAGS = [flag for flag in m.CFLAGS if flag not in platform_flags]
            m.after(
                "CFLAGS",
                Switch(
                    {
                        "OS_DARWIN AND ARCH_AARCH64": Linkable(CFLAGS=DARWIN_ARM64_CFLAGS),
                        "default": Linkable(CFLAGS=platform_flags, SRCS=platform_sources),
                    }
                ),
            )


openssl = NixProject(
    arcdir="contrib/libs/openssl-3",
    nixattr="openssl",
    ignore_commands=["bash", "perl"],
    put_with={"openssl": ["apps"]},
    install_targets=["crypto", "openssl", "ssl"],
    put={"ssl": "."},
    disable_includes=[
        "efndef.h",
        "iosbdef.h",
        "rmidef.h",
        "sys/ldr.h",
        # if defined(OPENSSL_SYS_VXWORKS)
        "ioLib.h",
        "sockLib.h",
        "sysLib.h",
        "taskLib.h",
        "tickLib.h",
        "vxWorks.h",
        # if defined(OPENSSL_SYS_VMS)
        "descrip.h",
        "dvidef.h",
        "gen64def.h",
        "iledef.h",
        "iodef.h",
        "jpidef.h",
        "lib$routines.h",
        "libfildef.h",
        "libfisdef.h",
        "rms.h",
        "rmsdef.h",
        "times.h",
        "ssdef.h",
        "starlet.h",
        "str$routines.h",
        "stsdef.h",
        "syidef.h",
        "unixio.h",
        "spthread.h",
        "cextdecs.h(PROCESSHANDLE_GETMINE_)",
        "cextdecs.h(PROCESSHANDLE_DECOMPOSE_)",
        "cextdecs.h(PROCESS_DELAY_)",
        "spt_extensions.h",
        "fipscommon.h",
        "riscv_arch.def",
        "cipher_aes_ccm_hw_s390x.inc",
        "cipher_aes_ccm_hw_t4.inc",
        "cipher_aes_ccm_hw_rv64i.inc",
        "cipher_aes_ccm_hw_rv32i.inc",
        "cipher_aes_gcm_hw_s390x.inc",
        "cipher_aes_gcm_hw_t4.inc",
        "cipher_aes_gcm_hw_ppc.inc",
        "cipher_aes_gcm_hw_rv64i.inc",
        "cipher_aes_gcm_hw_rv32i.inc",
        "cipher_aes_hw_t4.inc",
        "cipher_aes_hw_s390x.inc",
        "cipher_aes_hw_rv64i.inc",
        "cipher_aes_hw_rv32i.inc",
        "cipher_aes_xts_s390x.inc",
        "cipher_camellia_hw_t4.inc",
        "cipher_sm4_ccm_hw_rv64i.inc",
        "cipher_sm4_gcm_hw_rv64i.inc",
        "cipher_sm4_hw_rv64i.inc",
        "cipher_sm4_xts_hw_rv64i.inc",
        # OPENSSL_NO_JITTER
        "jitterentropy.h",
        # OPENSSL_SYS_TANDEM
        "builtin.h",
        "tdmsig.h",
        # OPENSSL_NO_SCTP
        "netinet/sctp.h",
        # OPENSSL_NO_BROTLI
        "brotli/decode.h",
        "brotli/encode.h",
        # OPENSSL_NO_ZSTD
        "zstd.h",
        # SUN
        "atomic.h",
        # FreeBSD
        "sys/ktls.h",
        # Various
        "../crypto/aes/aes_core.c",
        "../vms_rms.h",
        "../bn_asm.c",
        "crypto/s390x_arch.h",
        "s390x_arch.h",
        "loongarch_arch.h",
        "LPdir_nyi.c",
        "LPdir_vms.c",
        "LPdir_win32.c",
        "LPdir_wince.c",
        "arch_32/f_impl.h",
        "arch_32/arch_intrinsics.h",
        "e_capi_err.h",
        "e_capi_err.c",
        "vms_term_sock.h",
    ],
    # fmt: off
    copy_sources=[
        "include/crypto/*.h",
        "include/openssl/*.h",
        "crypto/arm_arch.h",
        "crypto/rc4/rc4_local.h",
        "providers/implementations/ciphers/cipher_aes_hw_armv8.inc",
        "providers/implementations/ciphers/cipher_aes_gcm_hw_armv8.inc",
        "providers/implementations/rands/seeding/rand_cpu_arm64.c",
    ] + CRYPTO_C_SRCS + DARWIN_ARM64_SM2_SRCS,
    # fmt: on
    platform_dispatchers=[
        "crypto/buildinf.h",
        "include/crypto/bn_conf.h",
        "include/crypto/dso_conf.h",
        "include/openssl/opensslconf.h",
    ],
    keep_paths=[
        "asm-kept",
        "openssl.package.json",
        "sanitizers.h",
        "crypto/ubsan.supp",
    ],
    post_install=post_install,
)
