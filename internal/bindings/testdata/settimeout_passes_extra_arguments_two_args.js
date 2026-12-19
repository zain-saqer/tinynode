let runs = 0
setTimeout((...args) => {
    runs++
    if (args.length !== 2 || args[0] !== "a" || args[1] !== 2) {
        throw new Error(`args = ${JSON.stringify(args)}, want ["a",2]`)
    }
}, 1, "a", 2)
