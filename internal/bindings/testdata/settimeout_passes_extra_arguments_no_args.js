let runs = 0
setTimeout((...args) => {
    runs++
    if (args.length !== 0) {
        throw new Error(`args = ${JSON.stringify(args)}, want []`)
    }
}, 1)
