let runs = 0
const o = {}
setTimeout((x) => {
    runs++
    if (x !== o) {
        throw new Error("callback got a different object than was passed")
    }
}, 1, o)
