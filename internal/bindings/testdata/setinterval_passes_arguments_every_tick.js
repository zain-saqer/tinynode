let runs = 0
let interval = setInterval((...args) => {
    runs++
    if (args.length !== 2 || args[0] !== "a" || args[1] !== 2) {
        throw new Error(`args = ${JSON.stringify(args)}, want ["a",2]`)
    }
    if (runs === 10) {
        clearInterval(interval)
    }
}, 1, "a", 2)
